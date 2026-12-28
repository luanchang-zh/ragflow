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

package memory

import (
	"sort"
)

type SpoolManifestSummary struct {
	BatchID   string `json:"batch_id"`
	State     string `json:"state"`
	Reason    string `json:"reason,omitempty"`
	Host      string `json:"host,omitempty"`
	MemoryID  string `json:"memory_id,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	AgentID   string `json:"agent_id,omitempty"`
	TurnCount int    `json:"turn_count"`
	CreatedAt string `json:"created_at,omitempty"`
	UpdatedAt string `json:"updated_at,omitempty"`
	RawID     string `json:"raw_id,omitempty"`
}

type SpoolInspect struct {
	TurnCount       int                    `json:"turn_count"`
	SnapshotCount   int                    `json:"snapshot_count"`
	SessionCount    int                    `json:"session_count"`
	EndedCount      int                    `json:"ended_count"`
	ManifestCounts  map[string]int         `json:"manifest_counts"`
	ManifestList    []SpoolManifestSummary `json:"manifest_list,omitempty"`
	UsageBytes      int64                  `json:"usage_bytes"`
	PendingSnapshot []string               `json:"pending_snapshots,omitempty"`
}

func (s *SpoolStore) Inspect() (*SpoolInspect, error) {
	info := &SpoolInspect{ManifestCounts: map[string]int{}}
	if turns, err := s.listJSON(s.turnsDir()); err != nil {
		return nil, err
	} else {
		info.TurnCount = len(turns)
	}
	if snaps, err := s.listJSON(s.snapshotsDir()); err != nil {
		return nil, err
	} else {
		info.SnapshotCount = len(snaps)
	}
	if sessions, err := s.listJSON(s.sessionsDir()); err != nil {
		return nil, err
	} else {
		info.SessionCount = len(sessions)
	}
	if ended, err := s.listJSON(s.endedDir()); err != nil {
		return nil, err
	} else {
		info.EndedCount = len(ended)
	}
	manifestNames, err := s.listJSON(s.manifestsDir())
	if err != nil {
		return nil, err
	}
	for _, name := range manifestNames {
		manifest, readErr := s.ReadManifest(name)
		if readErr != nil {
			continue
		}
		info.ManifestCounts[manifest.State]++
		summary := SpoolManifestSummary{
			BatchID: manifest.BatchID, State: manifest.State, Reason: manifest.LastReason,
			Host: manifest.Target.Host, MemoryID: manifest.Target.MemoryID,
			SessionID: manifest.Source.SessionID, AgentID: manifest.Target.AgentID,
			TurnCount: len(manifest.Members), RawID: manifest.RawID,
			CreatedAt: manifest.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
			UpdatedAt: manifest.UpdatedAt.Format("2006-01-02T15:04:05Z07:00"),
		}
		info.ManifestList = append(info.ManifestList, summary)
	}
	sort.Slice(info.ManifestList, func(i, j int) bool {
		if info.ManifestList[i].CreatedAt == info.ManifestList[j].CreatedAt {
			return info.ManifestList[i].BatchID < info.ManifestList[j].BatchID
		}
		return info.ManifestList[i].CreatedAt < info.ManifestList[j].CreatedAt
	})
	// Include orphan temporary files only when they are real pending files;
	// ignore hidden atomic-write temp files.
	info.UsageBytes = s.UsageBytes()
	return info, nil
}
