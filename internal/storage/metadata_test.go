package storage

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

func TestPendingMetadataVectors(t *testing.T) {
	var fixture struct {
		Version int
		Key     string `json:"pending_key"`
		Pending []struct {
			Name, Value string
			Valid       bool
		}
	}
	data, err := os.ReadFile("../../spec/vectors/format_boundaries_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil || fixture.Version != 1 || len(fixture.Pending) != 7 {
		t.Fatal("invalid metadata fixture", err)
	}
	key, err := hex.DecodeString(fixture.Key)
	if err != nil || string(key) != BranchKey(5, Hash{1}, "main") {
		t.Fatal("invalid key", err)
	}
	for _, tc := range fixture.Pending {
		value, err := hex.DecodeString(tc.Value)
		if err != nil || validEntry(string(key), string(value)) != tc.Valid {
			t.Fatal(tc.Name, err)
		}
		if tc.Name == "creation" && (!tc.Valid || len(value) != 50) {
			t.Fatal("invalid creation intent")
		}
	}
}
