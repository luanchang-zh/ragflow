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
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	SpoolVersion = 1

	SpoolStatePending   = "pending"
	SpoolStateConfirmed = "confirmed"
	SpoolStateRejected  = "rejected"

	SpoolPendingMaxAge  = 7 * 24 * time.Hour
	SpoolSnapshotMaxAge = 24 * time.Hour
	SpoolMaxBatchTurns  = 100

	spoolDirTurns     = "turns"
	spoolDirManifests = "manifests"
	spoolDirSnapshots = "snapshots"
	spoolDirSessions  = "sessions"
	spoolDirEnded     = "ended"
)

var ErrSpoolCapacity = errors.New("local memory spool capacity reached")

// SpoolTarget is the frozen capture destination of one turn. It deliberately
// contains no credential; the CLI freezes it at turn start so a later target
// switch cannot redirect an in-flight turn.
type SpoolTarget struct {
	InstanceID string `json:"instance_id,omitempty"`
	ServerURL  string `json:"server_url,omitempty"`
	MemoryID   string `json:"memory_id"`
	Host       string `json:"host"`
	AgentID    string `json:"agent_id"`
	UserID     string `json:"user_id"`
	Identity   string `json:"identity"`
}

func (t SpoolTarget) GroupKey() string {
	return SpoolKeyHash(t.InstanceID, t.ServerURL, t.Identity, t.MemoryID, t.Host, t.AgentID, t.UserID)
}

type SpoolSource struct {
	Host      string `json:"host"`
	SessionID string `json:"session_id"`
	AgentID   string `json:"agent_id"`
	UserID    string `json:"user_id"`
}

// SpoolTurn is the only per-turn file consumed by Desktop. Detailed host
// events and half-turn state never enter this file.
type SpoolTurn struct {
	Version        int         `json:"version"`
	TurnID         string      `json:"turn_id"`
	Target         SpoolTarget `json:"target"`
	Source         SpoolSource `json:"source"`
	ConversationAt string      `json:"conversation_at"`
	CompletedAt    time.Time   `json:"completed_at"`
	Turn           Turn        `json:"turn"`
}

// SpoolSnapshot keeps only the already-redacted question, safe attachment
// metadata, and frozen target while a turn is in flight. It is never delivered
// as a batch member and is removed once the turn terminates.
type SpoolSnapshot struct {
	Version        int          `json:"version"`
	TurnID         string       `json:"turn_id"`
	Target         SpoolTarget  `json:"target"`
	Host           string       `json:"host"`
	SessionID      string       `json:"session_id"`
	ConversationAt string       `json:"conversation_at"`
	Prompt         string       `json:"prompt,omitempty"`
	Attachments    []Attachment `json:"attachments,omitempty"`
	CWD            string       `json:"cwd,omitempty"`
	CreatedAt      time.Time    `json:"created_at"`
	ExpiresAt      time.Time    `json:"expires_at"`
}

// SpoolSession is small reminder/sequence metadata. It never contains turn
// content or tool output.
type SpoolSession struct {
	Version          int             `json:"version"`
	Host             string          `json:"host"`
	SessionID        string          `json:"session_id"`
	MemoryID         string          `json:"memory_id"`
	TurnCount        int             `json:"turn_count"`
	Reminded         bool            `json:"reminded,omitempty"`
	CompactedPending bool            `json:"compacted_pending,omitempty"`
	LastRemindedTurn string          `json:"last_reminded_turn_id,omitempty"`
	SeenTurns        map[string]bool `json:"seen_turns,omitempty"`
	CompletedTurns   map[string]bool `json:"completed_turns,omitempty"`
	UpdatedAt        time.Time       `json:"updated_at"`
}

type SpoolSessionEnded struct {
	Version   int       `json:"version"`
	Host      string    `json:"host"`
	SessionID string    `json:"session_id"`
	EndedAt   time.Time `json:"ended_at"`
}

// SpoolManifest fixes a batch before its first delivery. It stores references
// to immutable turn files, never a copy of their content.
type SpoolManifest struct {
	Version        int                   `json:"version"`
	BatchID        string                `json:"batch_id"`
	IdempotencyKey string                `json:"idempotency_key"`
	Target         SpoolTarget           `json:"target"`
	Source         SpoolSource           `json:"source"`
	State          string                `json:"state"`
	Members        []SpoolManifestMember `json:"members"`
	CreatedAt      time.Time             `json:"created_at"`
	UpdatedAt      time.Time             `json:"updated_at"`
	RawID          string                `json:"raw_id,omitempty"`
	LastReason     string                `json:"last_reason,omitempty"`
}

type SpoolManifestMember struct {
	File          string `json:"file"`
	TurnID        string `json:"turn_id"`
	TrimProgress  bool   `json:"trim_progress,omitempty"`
	KeepExecution *int   `json:"keep_execution,omitempty"`
}

func SpoolKeyHash(parts ...string) string {
	h := sha256.New()
	for i, part := range parts {
		if i > 0 {
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func SpoolTurnFileName(host, sessionID, turnID string) string {
	return "turn-" + SpoolKeyHash(host, sessionID, turnID) + ".json"
}

func SpoolManifestFileName(batchID string) string {
	return "batch-" + SpoolKeyHash(batchID) + ".json"
}

func SpoolSnapshotFileName(host, sessionID, turnID string) string {
	return "snap-" + SpoolKeyHash(host, sessionID, turnID) + ".json"
}

func SpoolSessionFileName(host, memoryID, sessionID string) string {
	return "sess-" + SpoolKeyHash(host, memoryID, sessionID) + ".json"
}

func SpoolEndedFileName(host, sessionID string) string {
	return "end-" + SpoolKeyHash(host, sessionID) + ".json"
}

type SpoolStore struct {
	StateDir string
}

func OpenSpoolStore(stateDir string) *SpoolStore {
	return &SpoolStore{StateDir: filepath.Clean(stateDir)}
}

func (s *SpoolStore) root() string         { return filepath.Join(s.StateDir, "spool") }
func (s *SpoolStore) turnsDir() string     { return filepath.Join(s.root(), spoolDirTurns) }
func (s *SpoolStore) manifestsDir() string { return filepath.Join(s.root(), spoolDirManifests) }
func (s *SpoolStore) snapshotsDir() string { return filepath.Join(s.root(), spoolDirSnapshots) }
func (s *SpoolStore) sessionsDir() string  { return filepath.Join(s.root(), spoolDirSessions) }
func (s *SpoolStore) endedDir() string     { return filepath.Join(s.root(), spoolDirEnded) }

func ensureSpoolPrivateDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("invalid spool directory: %s", dir)
	}
	return os.Chmod(dir, 0o700)
}

func (s *SpoolStore) ensureDirs() error {
	for _, dir := range []string{s.root(), s.turnsDir(), s.manifestsDir(), s.snapshotsDir(), s.sessionsDir(), s.endedDir()} {
		if err := ensureSpoolPrivateDir(dir); err != nil {
			return err
		}
	}
	return nil
}

func writePrivateAtomic(dir, path string, data []byte) error {
	if err := ensureSpoolPrivateDir(dir); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".spool-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(name)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func readJSONFile(path string, out any) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("invalid spool file: %s", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return err
	}
	return nil
}

func (s *SpoolStore) listJSON(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") || entry.IsDir() {
			continue
		}
		if info, statErr := entry.Info(); statErr != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func (s *SpoolStore) UsageBytes() int64 {
	var total int64
	for _, dir := range []string{s.turnsDir(), s.manifestsDir()} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			if info, infoErr := entry.Info(); infoErr == nil && info.Mode().IsRegular() {
				total += info.Size()
			}
		}
	}
	return total
}

func ValidateSpoolTurn(t SpoolTurn) *Error {
	if t.Version != 0 && t.Version != SpoolVersion {
		return InvalidArgument("unsupported spool turn version")
	}
	if strings.TrimSpace(t.TurnID) == "" || utf8.RuneCountInString(t.TurnID) > 256 {
		return InvalidArgument("spool turn_id is required")
	}
	if strings.TrimSpace(t.Target.MemoryID) == "" || strings.TrimSpace(t.Target.Host) == "" ||
		strings.TrimSpace(t.Source.Host) == "" || strings.TrimSpace(t.Source.SessionID) == "" {
		return InvalidArgument("spool target and source are required")
	}
	if host, err := NormalizeHost(t.Target.Host); err != nil || host != t.Target.Host {
		return InvalidArgument("spool target host must be canonical")
	}
	if host, err := NormalizeHost(t.Source.Host); err != nil || host != t.Source.Host || host != t.Target.Host {
		return InvalidArgument("spool source host must match target host")
	}
	for _, v := range []string{t.Target.MemoryID, t.Target.AgentID, t.Target.UserID, t.Target.Identity, t.Source.SessionID, t.Target.ServerURL, t.Target.InstanceID} {
		if len(v) > 1024 {
			return InvalidArgument("spool target or source field is too long")
		}
	}
	if t.CompletedAt.IsZero() {
		return InvalidArgument("spool completed_at is required")
	}
	return ValidateTurn(t.Turn, 0)
}

func (s *SpoolStore) PublishTurn(t SpoolTurn, maxBytes int64) error {
	if e := ValidateSpoolTurn(t); e != nil {
		return e
	}
	if t.Version == 0 {
		t.Version = SpoolVersion
	}
	encoded, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if maxBytes <= 0 {
		maxBytes = DefaultQueueMaxBytes
	}
	if err := s.ensureDirs(); err != nil {
		return err
	}
	path := filepath.Join(s.turnsDir(), SpoolTurnFileName(t.Source.Host, t.Source.SessionID, t.TurnID))
	if _, statErr := os.Lstat(path); statErr == nil {
		return nil
	}
	if s.UsageBytes()+int64(len(encoded)) > maxBytes {
		return ErrSpoolCapacity
	}
	return writePrivateAtomic(s.turnsDir(), path, encoded)
}

// ReplaceSnapshot updates an existing snapshot atomically (used only to merge
// additional already-redacted attachment metadata for the same turn).
func (s *SpoolStore) ReplaceSnapshot(snap SpoolSnapshot) error {
	if snap.TurnID == "" || snap.Host == "" || snap.SessionID == "" || snap.Target.MemoryID == "" {
		return InvalidArgument("snapshot is incomplete")
	}
	if err := s.ensureDirs(); err != nil {
		return err
	}
	snap.Version = SpoolVersion
	encoded, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return err
	}
	return writePrivateAtomic(s.snapshotsDir(), s.SnapshotPath(snap.Host, snap.SessionID, snap.TurnID), append(encoded, '\n'))
}

func (s *SpoolStore) ReadTurnFile(name string) (SpoolTurn, error) {
	if filepath.Base(name) != name || !strings.HasSuffix(name, ".json") || strings.HasPrefix(name, ".") {
		return SpoolTurn{}, fmt.Errorf("invalid turn file name")
	}
	var turn SpoolTurn
	if err := readJSONFile(filepath.Join(s.turnsDir(), name), &turn); err != nil {
		return SpoolTurn{}, err
	}
	if turn.Version != SpoolVersion {
		return SpoolTurn{}, fmt.Errorf("unsupported spool turn version %d", turn.Version)
	}
	if e := ValidateSpoolTurn(turn); e != nil {
		return SpoolTurn{}, e
	}
	return turn, nil
}

func (s *SpoolStore) ListTurnFiles() ([]string, error) {
	return s.listJSON(s.turnsDir())
}

func (s *SpoolStore) RemoveTurnFile(name string) error {
	if filepath.Base(name) != name || !strings.HasSuffix(name, ".json") || strings.HasPrefix(name, ".") {
		return fmt.Errorf("invalid turn file name")
	}
	err := os.Remove(filepath.Join(s.turnsDir(), name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (s *SpoolStore) SnapshotPath(host, sessionID, turnID string) string {
	return filepath.Join(s.snapshotsDir(), SpoolSnapshotFileName(host, sessionID, turnID))
}

func (s *SpoolStore) SaveSnapshot(snap SpoolSnapshot) (bool, error) {
	if snap.Version == 0 {
		snap.Version = SpoolVersion
	}
	if snap.TurnID == "" || snap.Host == "" || snap.SessionID == "" || snap.Target.MemoryID == "" {
		return false, InvalidArgument("snapshot is incomplete")
	}
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now()
	}
	if snap.ExpiresAt.IsZero() {
		snap.ExpiresAt = snap.CreatedAt.Add(SpoolSnapshotMaxAge)
	}
	if err := s.ensureDirs(); err != nil {
		return false, err
	}
	path := s.SnapshotPath(snap.Host, snap.SessionID, snap.TurnID)
	if _, err := os.Lstat(path); err == nil {
		return false, nil
	}
	encoded, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return false, err
	}
	if err := writePrivateAtomic(s.snapshotsDir(), path, append(encoded, '\n')); err != nil {
		return false, err
	}
	return true, nil
}

func (s *SpoolStore) ReadSnapshot(host, sessionID, turnID string) (*SpoolSnapshot, error) {
	var snap SpoolSnapshot
	if err := readJSONFile(s.SnapshotPath(host, sessionID, turnID), &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

func (s *SpoolStore) DeleteSnapshot(host, sessionID, turnID string) error {
	err := os.Remove(s.SnapshotPath(host, sessionID, turnID))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (s *SpoolStore) ListSnapshots(host, sessionID string) ([]SpoolSnapshot, error) {
	names, err := s.listJSON(s.snapshotsDir())
	if err != nil {
		return nil, err
	}
	out := make([]SpoolSnapshot, 0)
	for _, name := range names {
		var snap SpoolSnapshot
		if readJSONFile(filepath.Join(s.snapshotsDir(), name), &snap) != nil {
			continue
		}
		if snap.Host != host || snap.SessionID != sessionID {
			continue
		}
		out = append(out, snap)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].TurnID < out[j].TurnID
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}

func (s *SpoolStore) DeleteSnapshotsForSession(host, sessionID string) error {
	snaps, err := s.ListSnapshots(host, sessionID)
	if err != nil {
		return err
	}
	for _, snap := range snaps {
		if err := s.DeleteSnapshot(snap.Host, snap.SessionID, snap.TurnID); err != nil {
			return err
		}
	}
	return nil
}

func (s *SpoolStore) PruneSnapshots(now time.Time) (int, error) {
	names, err := s.listJSON(s.snapshotsDir())
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, name := range names {
		path := filepath.Join(s.snapshotsDir(), name)
		var snap SpoolSnapshot
		if readJSONFile(path, &snap) != nil || (!snap.ExpiresAt.IsZero() && now.After(snap.ExpiresAt)) ||
			(snap.ExpiresAt.IsZero() && snap.CreatedAt.Add(SpoolSnapshotMaxAge).Before(now)) {
			if os.Remove(path) == nil {
				removed++
			}
		}
	}
	return removed, nil
}

func (s *SpoolStore) SessionPath(host, memoryID, sessionID string) string {
	return filepath.Join(s.sessionsDir(), SpoolSessionFileName(host, memoryID, sessionID))
}

func (s *SpoolStore) LoadSession(host, memoryID, sessionID string) (*SpoolSession, error) {
	var sess SpoolSession
	if err := readJSONFile(s.SessionPath(host, memoryID, sessionID), &sess); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return &SpoolSession{
				Version: SpoolVersion, Host: host, MemoryID: memoryID, SessionID: sessionID,
				SeenTurns: map[string]bool{}, CompletedTurns: map[string]bool{},
			}, nil
		}
		return nil, err
	}
	if sess.SeenTurns == nil {
		sess.SeenTurns = map[string]bool{}
	}
	if sess.CompletedTurns == nil {
		sess.CompletedTurns = map[string]bool{}
	}
	sess.Version = SpoolVersion
	return &sess, nil
}

func (s *SpoolStore) SaveSession(sess *SpoolSession) error {
	if sess == nil {
		return errors.New("session is nil")
	}
	if err := s.ensureDirs(); err != nil {
		return err
	}
	sess.Version = SpoolVersion
	encoded, err := json.MarshalIndent(sess, "", "  ")
	if err != nil {
		return err
	}
	return writePrivateAtomic(s.sessionsDir(), s.SessionPath(sess.Host, sess.MemoryID, sess.SessionID), append(encoded, '\n'))
}

func (s *SpoolStore) DeleteSessionsForHostSession(host, sessionID string) error {
	names, err := s.listJSON(s.sessionsDir())
	if err != nil {
		return err
	}
	for _, name := range names {
		path := filepath.Join(s.sessionsDir(), name)
		var sess SpoolSession
		if readJSONFile(path, &sess) != nil {
			continue
		}
		if sess.Host == host && sess.SessionID == sessionID {
			if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

func (s *SpoolStore) endedPath(host, sessionID string) string {
	return filepath.Join(s.endedDir(), SpoolEndedFileName(host, sessionID))
}

func (s *SpoolStore) WriteSessionEnded(host, sessionID string, now time.Time) error {
	if err := s.ensureDirs(); err != nil {
		return err
	}
	marker := SpoolSessionEnded{Version: SpoolVersion, Host: host, SessionID: sessionID, EndedAt: now}
	encoded, err := json.MarshalIndent(marker, "", "  ")
	if err != nil {
		return err
	}
	return writePrivateAtomic(s.endedDir(), s.endedPath(host, sessionID), append(encoded, '\n'))
}

func (s *SpoolStore) SessionEnded(host, sessionID string) bool {
	var marker SpoolSessionEnded
	if readJSONFile(s.endedPath(host, sessionID), &marker) != nil {
		return false
	}
	return marker.Host == host && marker.SessionID == sessionID
}

func (s *SpoolStore) ClearSessionEnded(host, sessionID string) error {
	err := os.Remove(s.endedPath(host, sessionID))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (s *SpoolStore) PruneSessionEnded(now time.Time) {
	names, err := s.listJSON(s.endedDir())
	if err != nil {
		return
	}
	for _, name := range names {
		path := filepath.Join(s.endedDir(), name)
		var marker SpoolSessionEnded
		if readJSONFile(path, &marker) != nil || marker.EndedAt.Add(SpoolPendingMaxAge).Before(now) {
			_ = os.Remove(path)
		}
	}
}

func (s *SpoolStore) ListManifestFiles() ([]string, error) {
	return s.listJSON(s.manifestsDir())
}

func (s *SpoolStore) ReadManifest(name string) (*SpoolManifest, error) {
	if filepath.Base(name) != name || !strings.HasSuffix(name, ".json") || strings.HasPrefix(name, ".") {
		return nil, fmt.Errorf("invalid manifest name")
	}
	var manifest SpoolManifest
	if err := readJSONFile(filepath.Join(s.manifestsDir(), name), &manifest); err != nil {
		return nil, err
	}
	if manifest.Version != SpoolVersion {
		return nil, fmt.Errorf("unsupported manifest version %d", manifest.Version)
	}
	if manifest.BatchID == "" || manifest.IdempotencyKey == "" || len(manifest.Members) == 0 || manifest.Target.MemoryID == "" {
		return nil, fmt.Errorf("manifest is incomplete")
	}
	return &manifest, nil
}

func (s *SpoolStore) SaveManifest(manifest *SpoolManifest) error {
	if manifest == nil || manifest.BatchID == "" {
		return errors.New("manifest is nil")
	}
	if err := s.ensureDirs(); err != nil {
		return err
	}
	manifest.Version = SpoolVersion
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return writePrivateAtomic(s.manifestsDir(), filepath.Join(s.manifestsDir(), SpoolManifestFileName(manifest.BatchID)), append(encoded, '\n'))
}

func (s *SpoolStore) RemoveManifest(batchID string) error {
	err := os.Remove(filepath.Join(s.manifestsDir(), SpoolManifestFileName(batchID)))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}
