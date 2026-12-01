CREATE TABLE inspection_sheet_snapshot(
 organization_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 inspection_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 asset_code VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 asset_name VARCHAR(120) NOT NULL,
 asset_location VARCHAR(120) NOT NULL,
 assignee_name VARCHAR(80) NOT NULL,
 captured_at DATETIME(6) NOT NULL,
 PRIMARY KEY(organization_id,inspection_id),
 FOREIGN KEY(organization_id,inspection_id) REFERENCES inspection(organization_id,id)
);
