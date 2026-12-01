package dev.portfolio.cmms;
import static dev.portfolio.cmms.CmmsService.Kind.*;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import javax.sql.DataSource;
import java.sql.*;
import java.nio.file.*;
import java.nio.channels.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

/** Selected concurrency acceptance cases, on one new disposable tenant. No schema/trigger change. */
public final class Stage6ConcurrencyAcceptanceChecks {
    static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    static final List<String> TABLES=List.of("organization","app_user","membership","app_session","resource_identity","asset","work_order","inspection","checklist_item","resource_event","completion_fact","deletion_receipt","idempotency_record","inspection_sheet_snapshot");
    static final Path OWNED = Path.of("evidence/stage6-concurrency-owned.safe.json");
    static final List<String> checks = new ArrayList<>();
    static JdbcTemplate root, main;
    static DataSource adminSource;
    static DemoService demo;
    static CmmsService service;
    static CmmsService.Actor admin, tech, techB, requester, viewer;
    static InspectionReport reports;
    static DataSource runtimeSource;
    static ObjectNode checkpoint;
    static String fixture, space, scope;
    static boolean cleaned, checkpointAccepted;
    static long purgeBlockedMillis;
    record Outcome(int status, Object result) {}
    interface Checked { void run() throws Exception; }
    static void ok(boolean value, String label) { if (!value) throw new AssertionError(label); checks.add(label); }
    static String id() { return UUID.randomUUID().toString(); }
    static ObjectNode object(String... fields) { var out=JSON.createObjectNode();for(int i=0;i<fields.length;i+=2)out.put(fields[i],fields[i+1]);return out; }
    static void regular(Path path) { for(Path at=path.toAbsolutePath();at!=null;at=at.getParent())if(Files.isSymbolicLink(at))throw new IllegalStateException("symlink_rejected"); }
    static void save() throws Exception {
        regular(OWNED);Path temp=Files.createTempFile(OWNED.getParent(),"concurrency-owned-",".tmp");
        try { Files.write(temp,JSON.writeValueAsBytes(checkpoint));try(var channel=FileChannel.open(temp,StandardOpenOption.WRITE)){channel.force(true);}
            Files.move(temp,OWNED,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temp); }
    }
    static void phase(String name,String status) throws Exception {
        if(!name.matches("[A-Z_]{1,80}")||!status.matches("[A-Z_]{1,40}"))throw new IllegalStateException("fixed_progress_label_required");
        if(checkpointAccepted){checkpoint.put("phase",name);save();}
        var progress=new LinkedHashMap<String,Object>();progress.put("status",status);progress.put("phase",name);
        progress.put("fixtureId",fixture);progress.put("checks",checks.size());progress.put("cases",List.copyOf(checks));
        progress.put("recordedAt",Instant.now().toString());progress.put("scope","selected native concurrency cases; no HTTP/PDF or whole campaign claim");
        String encoded=JSON.writerWithDefaultPrettyPrinter().writeValueAsString(progress);
        Files.writeString(Path.of("evidence/stage6-concurrency-progress.safe.json"),encoded);
        Path immutable=Path.of("evidence/stage6-concurrency-phase-"+name+"-"+status+".safe.json");regular(immutable);
        if(!Files.exists(immutable))Files.writeString(immutable,encoded,StandardOpenOption.CREATE_NEW);
    }
    static Object scalar(Object v) {
        if(v instanceof byte[] b)return HexFormat.of().formatHex(b);
        if(v instanceof Timestamp t)return t.toInstant().toString();
        if(v instanceof java.time.LocalDateTime t)return t.toString();
        if(v instanceof java.math.BigDecimal n)return n.toPlainString();return v;
    }
    static String projection() throws Exception {
        var all=new LinkedHashMap<String,List<String>>();
        for(String table:TABLES){var rows=new ArrayList<String>();for(var raw:root.queryForList("SELECT * FROM "+table)){
            var normalized=new TreeMap<String,Object>();raw.forEach((k,v)->normalized.put(k,scalar(v)));rows.add(JSON.writeValueAsString(normalized));
        }Collections.sort(rows);all.put(table,rows);}
        return CmmsService.sha(JSON.writeValueAsString(all));
    }
    static void cleanup() throws Exception {
        if(!checkpointAccepted||checkpoint==null||!checkpoint.has("visitorHash"))return;
        String hash=checkpoint.path("visitorHash").asText();if(!hash.matches("[a-f0-9]{64}"))throw new IllegalStateException("owned_hash_required");
        var rows=demo.db.queryForList("SELECT id,scope_id,state FROM demo_space WHERE visitor_hash=?",hash);
        if(rows.isEmpty()){checkpoint.put("state","NO_ROW_OBSERVED");save();cleaned=true;return;}
        ok(rows.size()==1,"cleanup_unique_owned_generation");var row=rows.getFirst();String found=row.get("id").toString(),org=row.get("scope_id").toString();
        ok((space==null||space.equals(found))&&(scope==null||scope.equals(org)),"cleanup_exact_owned_space_scope");
        space=found;scope=org;CmmsService.uuid(space);CmmsService.uuid(scope);checkpoint.put("spaceId",space).put("scopeId",scope);save();
        demo.tx.execute(tx->{demo.control();var current=demo.db.queryForMap("SELECT * FROM demo_space WHERE id=? AND scope_id=? FOR UPDATE",space,scope);
            if(!"DELETED".equals(current.get("state")))demo.drain(current);return null;});demo.tick();
        ok("DELETED".equals(root.queryForObject("SELECT state FROM demo_space WHERE id=?",String.class,space)),"owned_tenant_deleted");
        checkpoint.put("state","DELETED");save();cleaned=true;
    }




    enum Fault { NONE, WORK_EVENT, SECOND_CHECK, SNAPSHOT_INSERT, SNAPSHOT_DELETE, REPLY_SCRUB }
    static volatile Fault fault=Fault.NONE;
    static final java.util.concurrent.atomic.AtomicInteger faultStatements=new java.util.concurrent.atomic.AtomicInteger();
    static String primaryAsset;
    static String rid(CmmsService.Reply r){return r.body().get("id").toString();}
    static long count(String sql,Object...args){return root.queryForObject(sql,Long.class,args);}
    static CmmsService.Reply current(CmmsService.Kind kind,String id){return service.reply(admin,kind,id,200);}
    static CmmsService.Actor actor(ObjectNode request,String key){var body=request.deepCopy();body.put("actorKey",key);var value=demo.resolve(body);ok(space.equals(value.get("spaceId"))&&scope.equals(value.get("scopeId")),"same_owned_actor_"+key);var actor=service.authenticate("Bearer "+value.get("sessionToken"));if(!scope.equals(actor.organizationId()))throw new IllegalStateException("owned_actor_org_required");return actor;}
    static CmmsService.Reply create(CmmsService.Actor who,CmmsService.Kind kind,ObjectNode body)throws Exception{var r=service.command(who,kind,"create",null,id(),"POST","/api/v1/"+kind.path,null,body,a->service.create(a,kind,body));((ArrayNode)checkpoint.get(kind==ASSET?"assetIds":kind==WORK_ORDER?"workIds":"inspectionIds")).add(rid(r));save();return r;}
    static CmmsService.Reply work(String asset)throws Exception{return create(requester,WORK_ORDER,object("assetId",asset,"title","자기 경합 정비","symptom","합성 증상만 확인합니다.","priority","NORMAL"));}
    static ArrayNode checklist(String prefix){return JSON.createArrayNode().add(JSON.createObjectNode().put("position",1).put("label",prefix+" 체결")).add(JSON.createObjectNode().put("position",2).put("label",prefix+" 윤활"));}
    static CmmsService.Reply inspection(String asset,String date)throws Exception{var b=object("assetId",asset,"title","자기 점검지 검증","scheduledDate",date,"assigneeId",tech.userId());b.set("checklist",checklist("초기"));return create(admin,INSPECTION,b);}
    static ObjectNode results(){var b=object("summary","체결 정상, 윤활 재확인 필요");b.putArray("results").addObject().put("position",1).put("outcome","PASS");((ArrayNode)b.get("results")).addObject().put("position",2).put("outcome","FAIL").put("note","합성 윤활 부족");return b;}
    static CmmsService.Reply act(CmmsService.Actor who,CmmsService.Kind kind,CmmsService.Reply old,String action,JsonNode body,String key){String resource=rid(old);return service.command(who,kind,action,resource,key,"POST","/api/v1/"+kind.path+"/"+resource+"/"+action,old.etag(),body,a->Set.of("archive","restore").contains(action)?service.lifecycle(a,kind,resource,old.etag(),action,body):service.action(a,kind,resource,old.etag(),action,body));}
    static CmmsService.Reply lifecycle(CmmsService.Kind kind,CmmsService.Reply old,String action){return act(admin,kind,old,action,JSON.createObjectNode(),id());}
    static CmmsService.Reply patchAsset(String asset,String location){var previous=current(ASSET,asset);var body=object("location",location);return service.command(admin,ASSET,"patch",asset,id(),"PATCH","/api/v1/assets/"+asset,previous.etag(),body,a->service.patch(a,ASSET,asset,previous.etag(),body));}
    static CmmsService.Reply purge(CmmsService.Kind kind,CmmsService.Reply old,String key){String resource=rid(old);var body=JSON.createObjectNode();return service.command(admin,kind,"delete",resource,key,"DELETE","/api/v1/"+kind.path+"/"+resource,old.etag(),body,a->service.purge(a,kind,resource,old.etag()));}
    static void rejected(int status,String label,Checked work)throws Exception{String before=projection();try{work.run();throw new AssertionError("expected_selected_rejection_missing");}catch(Problem p){ok(p.status==status,label);}ok(before.equals(projection()),label+"_all_fourteen_tables_exact");}
    static List<Outcome> race(Callable<Object> left,Callable<Object> right)throws Exception{try(var pool=Executors.newFixedThreadPool(2)){var go=new CountDownLatch(1);var values=new ArrayList<Future<Outcome>>();for(var call:List.of(left,right))values.add(pool.submit(()->{go.await();try{return new Outcome(200,call.call());}catch(Problem p){return new Outcome(p.status,null);}}));go.countDown();return List.of(values.get(0).get(12,TimeUnit.SECONDS),values.get(1).get(12,TimeUnit.SECONDS));}}
    static void inject(Fault point,int expected,String label,Checked work)throws Exception{faultStatements.set(0);fault=point;try{rejected(expected,label,work);}finally{fault=Fault.NONE;}ok(faultStatements.get()==(point==Fault.SECOND_CHECK?2:1),label+"_fixed_statement_observed");}
    static Map<String,Object> report(String inspection){return reports.get(admin,inspection,Map.of());}
    static Set<String> ids(Map<String,Object> page){var out=new HashSet<String>();for(var item:(List<?>)page.get("items"))out.add(((Map<?,?>)item).get("id").toString());return out;}
    static void run()throws Exception{
        ok(count("SELECT COUNT(*) FROM demo_space WHERE state<>'DELETED'")==0,"api_stopped_no_active_tenant");String baseline=projection();String visitor=Base64.getUrlEncoder().withoutPadding().encodeToString(java.security.SecureRandom.getSeed(32));
        checkpoint=object("kind","CMMS_CONCURRENCY_ACCEPTANCE_OWNED_V1","fixtureId",fixture,"visitorHash",DemoService.sha(visitor),"state","PROVISIONING");for(String name:List.of("assetIds","workIds","inspectionIds"))checkpoint.putArray(name);checkpointAccepted=true;save();
        var request=object("visitorKey",visitor,"issuedAt",Instant.ofEpochMilli(System.currentTimeMillis()).toString(),"actorKey","managerA");var opened=demo.resolve(request);space=opened.get("spaceId").toString();scope=opened.get("scopeId").toString();checkpoint.put("spaceId",space).put("scopeId",scope).put("state","ACTIVE");save();admin=service.authenticate("Bearer "+opened.get("sessionToken"));tech=actor(request,"technicianA");techB=actor(request,"technicianB");requester=actor(request,"requesterA");viewer=actor(request,"viewerA");primaryAsset=root.queryForObject("SELECT id FROM asset WHERE organization_id=?",String.class,scope);
        String literal="합성 %_\\ 점검구역";patchAsset(primaryAsset,literal);var cleanAsset=create(admin,ASSET,object("code","RACE-CLEAN","name","자기 참조 경합 설비","location","합성 일반 구역","responsibleUserId",tech.userId()));
        var w1=act(admin,WORK_ORDER,work(primaryAsset),"assign",object("assigneeId",tech.userId()),id());w1=act(tech,WORK_ORDER,w1,"start",JSON.createObjectNode(),id());final var started=w1;var doneBody=object("result","합성 체결 조정 완료");String completeKey=id();
        inject(Fault.WORK_EVENT,503,"work_completion_late_event_failure",()->act(tech,WORK_ORDER,started,"complete",doneBody,completeKey));
        var same=race(()->act(tech,WORK_ORDER,started,"complete",doneBody,completeKey),()->act(tech,WORK_ORDER,started,"complete",doneBody,completeKey));ok(same.stream().allMatch(x->x.status()==200)&&same.stream().filter(x->((CmmsService.Reply)x.result()).replay()).count()==1,"same_original_work_complete_key_one_effect_one_replay");w1=(CmmsService.Reply)same.getFirst().result();ok(count("SELECT COUNT(*) FROM completion_fact WHERE organization_id=? AND resource_id=?",scope,rid(w1))==1,"work_complete_fact_once");
        var archivedWork=lifecycle(WORK_ORDER,w1,"archive");
        try{root.update("UPDATE membership SET active=FALSE WHERE organization_id=? AND user_id=?",scope,tech.userId());rejected(409,"fresh_restore_inactive_assignee_denied",()->act(admin,WORK_ORDER,archivedWork,"restore",JSON.createObjectNode(),id()));rejected(401,"inactive_current_actor_precedes_cached_completion",()->act(tech,WORK_ORDER,started,"complete",doneBody,completeKey));}
        finally{root.update("UPDATE membership SET active=TRUE WHERE organization_id=? AND user_id=?",scope,tech.userId());}
        try{root.update("UPDATE membership SET role='VIEWER' WHERE organization_id=? AND user_id=?",scope,tech.userId());rejected(409,"fresh_restore_ineligible_assignee_role_denied",()->act(admin,WORK_ORDER,archivedWork,"restore",JSON.createObjectNode(),id()));}
        finally{root.update("UPDATE membership SET role='TECHNICIAN' WHERE organization_id=? AND user_id=?",scope,tech.userId());}
        w1=lifecycle(WORK_ORDER,archivedWork,"restore");ok("COMPLETED".equals(w1.body().get("status")),"restore_does_not_reverse_completion_state");
        phase("WORK_COMPLETION_AND_ELIGIBILITY","IN_PROGRESS");var reported2=work(primaryAsset);String beforeMember=projection();
        try(Connection external=adminSource.getConnection();var workers=Executors.newSingleThreadExecutor()){
            external.setAutoCommit(false);try(var statement=external.prepareStatement("UPDATE membership SET active=FALSE WHERE organization_id=? AND user_id=?")){statement.setString(1,scope);statement.setString(2,techB.userId());ok(statement.executeUpdate()==1,"owned_external_assignee_row_locked");}
            var began=new CountDownLatch(1);var pending=workers.submit(()->{began.countDown();try{act(admin,WORK_ORDER,reported2,"assign",object("assigneeId",techB.userId()),id());return 200;}catch(Problem e){return e.status;}});ok(began.await(2,TimeUnit.SECONDS),"assignment_worker_started");
            boolean waiting=false;long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(1);while(System.nanoTime()<until){if(count("SELECT COUNT(*) FROM performance_schema.data_lock_waits w JOIN performance_schema.data_locks b ON b.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID WHERE b.OBJECT_SCHEMA=DATABASE() AND b.OBJECT_NAME='membership' AND b.THREAD_ID=(SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID=?)",connectionId(external))>0){waiting=true;break;}Thread.sleep(10);}ok(waiting,"assignment_observed_waiting_for_owned_member_lock");external.commit();ok(pending.get(5,TimeUnit.SECONDS)==409,"assignment_rechecks_committed_inactive_assignee");
        }finally{root.update("UPDATE membership SET active=TRUE WHERE organization_id=? AND user_id=?",scope,techB.userId());}
        ok(beforeMember.equals(projection()),"external_membership_injection_restored_all_fourteen_tables_exact");
        var assigned=act(admin,WORK_ORDER,reported2,"assign",object("assigneeId",tech.userId()),id());var startAssign=race(()->act(tech,WORK_ORDER,assigned,"start",JSON.createObjectNode(),id()),()->act(admin,WORK_ORDER,assigned,"assign",object("assigneeId",techB.userId()),id()));
        ok(startAssign.get(0).status()==200&&startAssign.get(1).status()==412||startAssign.get(0).status()==403&&startAssign.get(1).status()==200,"start_reassign_exact_permission_version_pair");var w2=current(WORK_ORDER,rid(assigned));if("IN_PROGRESS".equals(w2.body().get("status")))w2=act(tech,WORK_ORDER,w2,"complete",doneBody,id());else w2=act(admin,WORK_ORDER,w2,"cancel",object("reason","자기 경합 경로 정리"),id());var terminalArchived=lifecycle(WORK_ORDER,w2,"archive");
        var restorePurge=race(()->lifecycle(WORK_ORDER,terminalArchived,"restore"),()->purge(WORK_ORDER,terminalArchived,id()));ok(restorePurge.get(0).status()==200&&restorePurge.get(1).status()==412||restorePurge.get(0).status()==404&&restorePurge.get(1).status()==200,"work_restore_purge_exact_single_winner");
        phase("WORK_RACES_AND_CURRENT_PARTICIPANT","IN_PROGRESS");
        var parent=race(()->lifecycle(ASSET,cleanAsset,"archive"),()->work(rid(cleanAsset)));ok(parent.get(0).status()==200&&parent.get(1).status()==409||parent.get(0).status()==409&&parent.get(1).status()==200,"asset_archive_new_work_one_winner");CmmsService.Reply w3;
        if(parent.get(1).status()==200)w3=(CmmsService.Reply)parent.get(1).result();else{lifecycle(ASSET,current(ASSET,rid(cleanAsset)),"restore");w3=work(rid(cleanAsset));}
        w3=act(requester,WORK_ORDER,w3,"cancel",object("reason","자기 종료 상태 복원 검사"),id());var terminal=lifecycle(WORK_ORDER,w3,"archive");var parentRestore=race(()->lifecycle(ASSET,current(ASSET,rid(cleanAsset)),"archive"),()->lifecycle(WORK_ORDER,terminal,"restore"));ok(parentRestore.get(0).status()==200&&Set.of(200,409).contains(parentRestore.get(1).status()),"terminal_restore_parent_archive_serial_pair");
        if(parentRestore.get(1).status()==200)ok("CANCELLED".equals(((CmmsService.Reply)parentRestore.get(1).result()).body().get("status")),"terminal_restore_keeps_cancelled_status");if(current(ASSET,rid(cleanAsset)).body().get("archivedAt")!=null)lifecycle(ASSET,current(ASSET,rid(cleanAsset)),"restore");
        var i1=inspection(primaryAsset,"2026-12-01");var valid=results();var missing=valid.deepCopy();((ArrayNode)missing.get("results")).remove(1);rejected(400,"missing_result_position_rejected",()->act(tech,INSPECTION,i1,"complete",missing,id()));var duplicate=valid.deepCopy();((ObjectNode)duplicate.path("results").get(1)).put("position",1);rejected(400,"duplicate_result_position_rejected",()->act(tech,INSPECTION,i1,"complete",duplicate,id()));var extra=valid.deepCopy();((ArrayNode)extra.get("results")).addObject().put("position",3).put("outcome","PASS");rejected(400,"extra_result_position_rejected",()->act(tech,INSPECTION,i1,"complete",extra,id()));var noNote=valid.deepCopy();((ObjectNode)noNote.path("results").get(1)).remove("note");rejected(400,"fail_note_required",()->act(tech,INSPECTION,i1,"complete",noNote,id()));var noSummary=valid.deepCopy();noSummary.put("summary","");rejected(400,"completion_summary_required",()->act(tech,INSPECTION,i1,"complete",noSummary,id()));
        String inspectionKey=id();inject(Fault.SECOND_CHECK,503,"second_check_update_failure",()->act(tech,INSPECTION,i1,"complete",valid,inspectionKey));inject(Fault.SNAPSHOT_INSERT,503,"snapshot_insert_failure",()->act(tech,INSPECTION,i1,"complete",valid,inspectionKey));var fixed=act(tech,INSPECTION,i1,"complete",valid,inspectionKey);String fixedId=rid(fixed);var fixedReport=report(fixedId);
        ok("AT_COMPLETION".equals(fixedReport.get("referenceSource"))&&((Number)fixedReport.get("passCount")).intValue()==1&&((Number)fixedReport.get("failCount")).intValue()==1,"same_completion_key_snapshot_and_exact_check_counts");
        String oldName=root.queryForObject("SELECT display_name FROM app_user WHERE id=?",String.class,tech.userId());try{patchAsset(primaryAsset,"합성 변경 구역");root.update("UPDATE app_user SET display_name=? WHERE id=?","합성 변경 담당",tech.userId());var changed=report(fixedId);ok(changed.get("asset").equals(fixedReport.get("asset"))&&changed.get("assignee").equals(fixedReport.get("assignee")),"completion_snapshot_location_and_display_name_immutable");}
        finally{root.update("UPDATE app_user SET display_name=? WHERE id=?",oldName,tech.userId());patchAsset(primaryAsset,literal);}
        ok(count("SELECT COUNT(*) FROM inspection_sheet_snapshot WHERE organization_id=? AND inspection_id=?",scope,fixedId)==1,"existing_own_snapshot_before_update_privilege_probe");try{main.update("UPDATE inspection_sheet_snapshot SET asset_name=asset_name WHERE organization_id=? AND inspection_id=?",scope,fixedId);throw new AssertionError("runtime_snapshot_update_allowed");}catch(org.springframework.dao.DataAccessException expected){checks.add("runtime_snapshot_update_denied");}
        String newFact=id();ok(count("SELECT COUNT(*) FROM completion_fact WHERE id=?",newFact)==0,"fresh_fact_id_before_unique_probe");String beforeFact=projection();try{root.update("INSERT INTO completion_fact SELECT ?,organization_id,asset_id,resource_id,kind,actor_id,total_checks,pass_count,fail_count,completed_at FROM completion_fact WHERE organization_id=? AND resource_id=?",newFact,scope,fixedId);throw new AssertionError("duplicate_resource_fact_allowed");}catch(org.springframework.dao.DuplicateKeyException expected){checks.add("distinct_id_same_resource_fact_unique_constraint");}ok(beforeFact.equals(projection()),"fact_unique_rejection_all_fourteen_tables_exact");
        var i2=inspection(primaryAsset,"2026-11-30");var two=race(()->act(tech,INSPECTION,i2,"complete",results(),id()),()->act(tech,INSPECTION,i2,"complete",results(),id()));ok(two.stream().filter(x->x.status()==200).count()==1&&two.stream().filter(x->x.status()==412).count()==1,"different_keys_inspection_complete_one_effect");String i2id=rid(i2);ok(count("SELECT COUNT(*) FROM completion_fact WHERE organization_id=? AND resource_id=?",scope,i2id)==1&&count("SELECT COUNT(*) FROM inspection_sheet_snapshot WHERE organization_id=? AND inspection_id=?",scope,i2id)==1,"inspection_duplicate_one_fact_one_snapshot");
        root.update("DELETE FROM inspection_sheet_snapshot WHERE organization_id=? AND inspection_id=?",scope,i2id);var legacy=report(i2id);ok("LEGACY_CURRENT_REFERENCE".equals(legacy.get("referenceSource")),"own_missing_snapshot_simulates_legacy_without_backfill");try{patchAsset(primaryAsset,"합성 현재 참조 변경");var after=report(i2id);ok(!after.get("asset").equals(legacy.get("asset"))&&after.get("notice").toString().contains("조회 시점"),"legacy_current_reference_changes_honestly");ok(report(fixedId).get("asset").equals(fixedReport.get("asset")),"registered_snapshot_unchanged_during_legacy_simulation");}
        finally{patchAsset(primaryAsset,literal);}ok(count("SELECT COUNT(*) FROM inspection_sheet_snapshot WHERE organization_id=? AND inspection_id=?",scope,i2id)==0,"legacy_get_does_not_backfill_snapshot");
        phase("SNAPSHOT_FAILURE_AND_LEGACY","IN_PROGRESS");
        var i3=inspection(rid(cleanAsset),"2026-12-31");String third=rid(i3);var beforeReport=reports.get(admin,third,Map.of("expectedVersion",i3.body().get("version").toString()));ok(((Number)beforeReport.get("inspectionVersion")).longValue()==((Number)i3.body().get("version")).longValue(),"report_expected_current_version_accepted");var began=new CountDownLatch(1);var resume=new CountDownLatch(1);var pause=new java.util.concurrent.atomic.AtomicBoolean(true);var hooked=new JdbcTemplate(runtimeSource){@Override public List<Map<String,Object>> queryForList(String sql,Object...args){var rows=super.queryForList(sql,args);if(sql.startsWith("SELECT m.role,x.expires_at")&&pause.compareAndSet(true,false)){began.countDown();try{if(!resume.await(4,TimeUnit.SECONDS))throw new IllegalStateException("rr_resume_timeout");}catch(InterruptedException e){Thread.currentThread().interrupt();throw new IllegalStateException("rr_interrupted");}}return rows;}};var rrTx=new JdbcTransactionManager(runtimeSource);var rrReport=new InspectionReport(new CmmsService(hooked,rrTx,JSON),rrTx);
        try(var pool=Executors.newSingleThreadExecutor()){var future=pool.submit(()->rrReport.get(admin,third,Map.of()));try{ok(began.await(3,TimeUnit.SECONDS),"rr_first_authorization_read_observed");var body=object("title","합성 변경된 예정 점검");body.set("checklist",checklist("변경"));service.command(admin,INSPECTION,"patch",third,id(),"PATCH","/api/v1/inspections/"+third,i3.etag(),body,a->service.patch(a,INSPECTION,third,i3.etag(),body));}finally{resume.countDown();}var stable=future.get(6,TimeUnit.SECONDS);ok(stable.get("title").equals(beforeReport.get("title"))&&stable.get("checklist").equals(beforeReport.get("checklist")),"report_rr_old_header_and_checks_one_snapshot");}ok(!report(third).get("title").equals(beforeReport.get("title")),"next_report_sees_new_header_and_checks");rejected(409,"report_stale_expected_version_rejected",()->reports.get(admin,third,Map.of("expectedVersion","1")));
        try{root.update("UPDATE membership SET active=FALSE WHERE organization_id=? AND user_id=?",scope,viewer.userId());rejected(401,"report_rechecks_current_active_viewer",()->reports.get(viewer,fixedId,Map.of()));}finally{root.update("UPDATE membership SET active=TRUE WHERE organization_id=? AND user_id=?",scope,viewer.userId());}
        String readBefore=projection();for(String query:List.of("%","_","\\"))ok(ids(service.list(admin,INSPECTION,Map.of("location",query,"limit","50"))).equals(Set.of(fixedId,i2id)),"literal_location_"+(query.equals("%")?"percent":query.equals("_")?"underscore":"backslash")+"_excludes_plain_location");ok(ids(service.list(admin,INSPECTION,Map.of("scheduledMonth","2026-11","limit","50"))).equals(Set.of(i2id)),"scheduled_november_not_completion_month");ok(ids(service.list(admin,INSPECTION,Map.of("scheduledMonth","2026-12","limit","50"))).equals(Set.of(fixedId,third)),"december_first_and_last_dates_included");var page=service.list(admin,INSPECTION,Map.of("scheduledMonth","2026-12","limit","1"));String cursor=(String)page.get("nextCursor");ok(cursor!=null,"actual_month_page_cursor");var next=service.list(admin,INSPECTION,Map.of("scheduledMonth","2026-12","limit","1","cursor",cursor));var union=new HashSet<String>(ids(page));ok(ids(page).size()==1&&ids(next).size()==1&&union.addAll(ids(next))&&union.equals(Set.of(fixedId,third))&&next.get("nextCursor")==null,"positive_month_cursor_two_pages_exact_no_duplicate");rejected(400,"cursor_month_scope_rejected",()->service.list(admin,INSPECTION,Map.of("scheduledMonth","2026-11","limit","1","cursor",cursor)));rejected(400,"cursor_location_scope_rejected",()->service.list(admin,INSPECTION,Map.of("scheduledMonth","2026-12","location","%","limit","1","cursor",cursor)));ok(ids(service.list(admin,INSPECTION,Map.of("scheduledMonth","9999-12"))).isEmpty(),"maximum_valid_scheduled_month_no_overflow");rejected(400,"invalid_scheduled_month_rejected",()->service.list(admin,INSPECTION,Map.of("scheduledMonth","2026-13")));ok(readBefore.equals(projection()),"all_report_and_filter_reads_leave_domain_projection_exact");
        phase("REPORT_RR_AND_FILTER_SCOPE","IN_PROGRESS");var archivedInspection=lifecycle(INSPECTION,fixed,"archive");String purgeKey=id();inject(Fault.SNAPSHOT_DELETE,503,"snapshot_delete_failure",()->purge(INSPECTION,archivedInspection,purgeKey));inject(Fault.REPLY_SCRUB,503,"post_snapshot_and_body_delete_scrub_failure",()->purge(INSPECTION,archivedInspection,purgeKey));var factBefore=root.queryForMap("SELECT * FROM completion_fact WHERE organization_id=? AND resource_id=?",scope,fixedId);var deleted=purge(INSPECTION,archivedInspection,purgeKey);ok(((Number)deleted.body().get("deletedInspectionSnapshots")).intValue()==1&&count("SELECT COUNT(*) FROM inspection_sheet_snapshot WHERE organization_id=? AND inspection_id=?",scope,fixedId)==0&&count("SELECT COUNT(*) FROM inspection WHERE organization_id=? AND id=?",scope,fixedId)==0&&count("SELECT COUNT(*) FROM checklist_item WHERE organization_id=? AND inspection_id=?",scope,fixedId)==0,"purge_snapshot_header_and_checks_removed");ok(factBefore.equals(root.queryForMap("SELECT * FROM completion_fact WHERE organization_id=? AND resource_id=?",scope,fixedId)),"retained_inspection_fact_all_columns_exact");rejected(404,"purged_report_not_readable",()->report(fixedId));var old=act(tech,INSPECTION,i1,"complete",valid,inspectionKey);ok(old.status()==410&&old.body().keySet().equals(Set.of("id","deleted"))&&Boolean.TRUE.equals(old.body().get("deleted")),"old_inspection_completion_reply_minimal410");ok(purge(INSPECTION,archivedInspection,purgeKey).replay(),"original_purge_key_replay");
        try{root.update("UPDATE membership SET role='REQUESTER' WHERE organization_id=? AND user_id=?",scope,admin.userId());rejected(403,"current_manager_permission_precedes_cached_purge",()->purge(INSPECTION,archivedInspection,purgeKey));}finally{root.update("UPDATE membership SET role='MANAGER' WHERE organization_id=? AND user_id=?",scope,admin.userId());}
        phase("PURGE_SNAPSHOT_AND_LATE_SCRUB","IN_PROGRESS");cleanup();ok(baseline.equals(projection()),"original_fourteen_tables_exact_after_cleanup");phase("CLEANED","SELECTED_CASES_PASS");var result=new LinkedHashMap<String,Object>();result.put("result","PASS");result.put("checks",checks.size());result.put("cases",checks);result.put("newTenant",1);result.put("newAssets",1);result.put("maximumWorkOrders",3);result.put("maximumInspections",3);result.put("actualWorkOrders",checkpoint.path("workIds").size());result.put("actualInspections",checkpoint.path("inspectionIds").size());result.put("ddlTriggersOrQuotaCounterInjection",false);result.put("ownMissingSnapshotSimulationOnly",true);result.put("scope","selected original CMMS participant/race/checklist/snapshot/RR/filter/fault assertions; no full old64/125 UI HTTP ACK or whole campaign claim");Files.writeString(Path.of("evidence/stage6-concurrency-acceptance.safe.json"),JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
    }
    static long connectionId(Connection c)throws SQLException{try(var statement=c.createStatement();var rows=statement.executeQuery("SELECT CONNECTION_ID()")){rows.next();return rows.getLong(1);}}
    static DataSource bounded(DataSource source){return new AbstractDataSource(){public Connection getConnection()throws SQLException{Connection actual=source.getConnection();try(var s=actual.createStatement()){s.execute("SET SESSION innodb_lock_wait_timeout=2");}
        return (Connection)java.lang.reflect.Proxy.newProxyInstance(Connection.class.getClassLoader(),new Class[]{Connection.class},(proxy,method,args)->{try{Object answer=method.invoke(actual,args);if(method.getName().equals("prepareStatement")&&args!=null&&args[0] instanceof String sql&&answer instanceof PreparedStatement statement){String fixed=sql.stripLeading().toUpperCase(Locale.ROOT);boolean relevant=fixed.startsWith("INSERT INTO RESOURCE_EVENT")||fixed.startsWith("UPDATE CHECKLIST_ITEM")||fixed.startsWith("INSERT INTO INSPECTION_SHEET_SNAPSHOT")||fixed.startsWith("DELETE FROM INSPECTION_SHEET_SNAPSHOT")||fixed.startsWith("UPDATE IDEMPOTENCY_RECORD SET RESPONSE_JSON");if(relevant)return java.lang.reflect.Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),new Class[]{PreparedStatement.class},(p,m,a)->{if(m.getName().equals("executeUpdate")){boolean hit=fault==Fault.WORK_EVENT&&fixed.startsWith("INSERT INTO RESOURCE_EVENT")||fault==Fault.SNAPSHOT_INSERT&&fixed.startsWith("INSERT INTO INSPECTION_SHEET_SNAPSHOT")||fault==Fault.SNAPSHOT_DELETE&&fixed.startsWith("DELETE FROM INSPECTION_SHEET_SNAPSHOT")||fault==Fault.REPLY_SCRUB&&fixed.startsWith("UPDATE IDEMPOTENCY_RECORD SET RESPONSE_JSON");if(fault==Fault.SECOND_CHECK&&fixed.startsWith("UPDATE CHECKLIST_ITEM")){if(faultStatements.incrementAndGet()==2)throw new SQLTransientException("owned_second_check_fault","45000");}else if(hit){faultStatements.incrementAndGet();throw new SQLTransientException("owned_fixed_statement_fault","45000");}}try{return m.invoke(statement,a);}catch(java.lang.reflect.InvocationTargetException e){throw e.getCause();}});}return answer;}catch(java.lang.reflect.InvocationTargetException e){throw e.getCause();}});
    }public Connection getConnection(String u,String p)throws SQLException{throw new SQLFeatureNotSupportedException();}};}
    public static void main(String[] args) throws Exception {
        boolean cleanupOnly=args.length==1&&"--cleanup-owned".equals(args[0]);if(!(args.length==0||cleanupOnly))throw new IllegalArgumentException("fixed_mode_only");
        Stage6Fixture.run();regular(OWNED);if(!cleanupOnly&&Files.exists(OWNED))throw new IllegalStateException("existing_checkpoint_cleanup_only");
        var runtime=bounded(Stage6Fixture.runtime());runtimeSource=runtime;adminSource=Stage6Fixture.admin();root=new JdbcTemplate(adminSource);main=new JdbcTemplate(runtime);fixture=RuntimeConfig.value("FIXTURE_ID");
        var managerTx=new JdbcTransactionManager(runtime);demo=new DemoService(main,managerTx,JSON);demo.timer.shutdownNow();demo.timer.awaitTermination(3,TimeUnit.SECONDS);
        service=new CmmsService(main,managerTx,JSON);reports=new InspectionReport(service,managerTx);
        Path lockPath=Path.of("evidence/stage6-concurrency-owned.lock");regular(OWNED);regular(lockPath);try(var channel=FileChannel.open(lockPath,StandardOpenOption.CREATE,StandardOpenOption.WRITE);var lock=channel.tryLock()){
            if(lock==null)throw new IllegalStateException("single_owned_test_worker_required");
            try {if(cleanupOnly){if(!Files.isRegularFile(OWNED)||Files.size(OWNED)>65536)throw new IllegalStateException("bounded_owned_checkpoint_required");checkpoint=(ObjectNode)JSON.readTree(Files.readAllBytes(OWNED));
                    ok("CMMS_CONCURRENCY_ACCEPTANCE_OWNED_V1".equals(checkpoint.path("kind").asText())&&fixture.equals(checkpoint.path("fixtureId").asText()),"cleanup_same_fixed_fixture_checkpoint");
                    ok(checkpoint.path("visitorHash").asText().matches("[a-f0-9]{64}")&&checkpoint.path("assetIds").isArray()&&checkpoint.path("assetIds").size()<=1&&checkpoint.path("workIds").isArray()&&checkpoint.path("workIds").size()<=3&&checkpoint.path("inspectionIds").isArray()&&checkpoint.path("inspectionIds").size()<=3,"cleanup_checkpoint_hash_and_bounded_ids");
                    checkpointAccepted=true;
                    space=checkpoint.path("spaceId").asText(null);scope=checkpoint.path("scopeId").asText(null);cleanup();System.out.println("CMMS_CONCURRENCY_OWNED_CLEANUP_ONLY");
                }else run();
            }catch(Throwable failure){String label=failure.getMessage()!=null&&failure.getMessage().matches("[a-z0-9_]{1,150}")?failure.getMessage():"private_details_suppressed";
                if(checkpointAccepted)try{phase(checkpoint.path("phase").asText("STOPPED"),"FAIL");}catch(Exception ignored){/* Preserve original failure; cleanup remains independent. */}
                System.err.println("CMMS_CONCURRENCY_STOP label="+label+" completedAssertions="+checks.size());throw new IllegalStateException("concurrency_acceptance_failed");
            }finally{try{if(!cleaned)cleanup();}finally{demo.stop();}}
        }
    }
}
