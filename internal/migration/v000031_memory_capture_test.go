//
//  Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//

package migration

import "testing"

func TestMemoryCaptureSchemaVersionIsNoopAndPreservesLegacyData(t *testing.T) {
	if appDatabaseVersion < 31 {
		t.Fatalf("application database version = %d, want monotonic version 31", appDatabaseVersion)
	}
	db := openSchemaMigrationDB(t)
	m := db.Migrator()
	apply := func() {
		t.Helper()
		if err := addMemoryCaptureSchema(t.Context(), db); err != nil {
			t.Fatal(err)
		}
	}
	apply()
	apply()
	if m.HasTable("memory_capture_operation") || m.HasTable("memory_raw_source") {
		t.Fatal("migration 31 must not create the removed capture tables on a fresh database")
	}
	// Simulate an already-migrated deployment that still has the old tables:
	// the no-op migration must keep the version boundary and preserve rows.
	if err := db.Exec(`CREATE TABLE memory_capture_operation (id varchar(64) primary key, state varchar(16))`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE TABLE memory_raw_source (id varchar(64) primary key, visible integer)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO memory_capture_operation (id, state) VALUES ('legacy-op', 'saved')`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO memory_raw_source (id, visible) VALUES ('legacy-source', 1)`).Error; err != nil {
		t.Fatal(err)
	}
	apply()
	var opCount, sourceCount int64
	if err := db.Table("memory_capture_operation").Where("id = ?", "legacy-op").Count(&opCount).Error; err != nil || opCount != 1 {
		t.Fatalf("legacy capture operation rows = %d, err %v", opCount, err)
	}
	if err := db.Table("memory_raw_source").Where("id = ?", "legacy-source").Count(&sourceCount).Error; err != nil || sourceCount != 1 {
		t.Fatalf("legacy raw source rows = %d, err %v", sourceCount, err)
	}
}

func TestFreshMigrationOmitsCaptureTables(t *testing.T) {
	db := openMigrationTestDB(t)
	if err := Migrate(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	latest, initialized, err := readVersion(t.Context(), db)
	if err != nil || !initialized || latest != appDatabaseVersion {
		t.Fatalf("version = %d initialized=%v err=%v, want %d/true", latest, initialized, err, appDatabaseVersion)
	}
	if db.Migrator().HasTable("memory_capture_operation") || db.Migrator().HasTable("memory_raw_source") {
		t.Fatal("fresh migration created removed capture tables")
	}
}
