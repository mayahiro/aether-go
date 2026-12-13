package ctl

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	a "github.com/mayahiro/aether-go"
)

type cliProcess string

func buildCLI(t *testing.T, name string) cliProcess {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if output, err := exec.CommandContext(t.Context(), "go", "build", "-o", path, "../../cmd/"+name).CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", name, err, output)
	}
	return cliProcess(path)
}

func (p cliProcess) run(t *testing.T, want int, args ...string) (string, string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), string(p), args...)
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatal(args, err)
		}
	}
	if code := cmd.ProcessState.ExitCode(); code != want {
		t.Fatalf("%v: exit %d, want %d\nstdout %s\nstderr %s", args, code, want, &out, &stderr)
	}
	return out.String(), stderr.String()
}

func (p cliProcess) help(t *testing.T, args ...string) string {
	t.Helper()
	out, stderr := p.run(t, 0, args...)
	if out == "" || stderr != "" {
		t.Fatal(args, out, stderr)
	}
	return out
}

func containsAll(t *testing.T, output string, words ...string) {
	t.Helper()
	for _, word := range words {
		if !strings.Contains(output, word) {
			t.Fatalf("missing %q in:\n%s", word, output)
		}
	}
}

func TestCommandHelpProcess(t *testing.T) {
	t.Setenv("AWS_ENDPOINT_URL", "https://private-endpoint.example")
	t.Setenv("AWS_REGION", "private-signing-region")
	ctl := buildCLI(t, "aetherctl")
	top := ctl.help(t, "help")
	if ctl.help(t, "-h") != top || ctl.help(t, "--help") != top {
		t.Fatal("inconsistent top-level help")
	}
	containsAll(t, top, "Usage: aetherctl <command> [action] [flags] <db>", "all flags before <db>",
		"[read-only, no lock]", "[writes, locks db]", "[writes, locks db, may create db]", "-h", "--help", "--json",
		"0 success", "1 execution", "2 invalid", "3 verify", "error.kind", "arguments", "already_open", "not_found", "corrupt",
		"corrupt_chunk", "missing_chunk", "ref_conflict", "sync_outcome_unknown", "model_mismatch", "incomplete_closure", "execution",
		"branch:<name>", "commit:<hex>", "AETHER_REMOTE_TOKEN", "AETHER_GCS_TOKEN", "GOOGLE_APPLICATION_CREDENTIALS", "STORAGE_EMULATOR_HOST", "Cloud Run", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
		"AWS_SESSION_TOKEN", "AWS_ENDPOINT_URL", "AWS_REGION=auto", "verify --strict", "compact --keep-last", "export --table")
	var check func([]commandSpec, []string)
	check = func(specs []commandSpec, prefix []string) {
		for _, c := range specs {
			path := append(slices.Clone(prefix), c.name)
			title := strings.Join(path, " ")
			containsAll(t, top, title)
			body := ctl.help(t, append([]string{"help"}, path...)...)
			if strings.Contains(body, "private-endpoint.example") || strings.Contains(body, "private-signing-region") {
				t.Fatal("environment value in help for", title)
			}
			for _, h := range []string{"-h", "--help"} {
				if ctl.help(t, append(slices.Clone(path), h)...) != body {
					t.Fatal(title, h)
				}
			}
			containsAll(t, body, "Usage: aetherctl "+title, placement, "https://github.com/mayahiro/aether-go/blob/main/docs/ai/CLI.md#aetherctl")
			if c.actions != nil {
				for _, child := range c.actions {
					containsAll(t, body, title+" "+child.name, child.summary)
				}
				check(c.actions, path)
				continue
			}
			containsAll(t, body, string(c.access), "Result:", "Examples", "--json data.db")
			c.flagSet(&options{}).VisitAll(func(v *flag.Flag) {
				prefix := "--"
				if v.Name == "h" {
					prefix = "-"
				}
				containsAll(t, body, "\n  "+prefix+v.Name+" ")
			})
		}
	}
	check(commands, nil)
	containsAll(t, top, "inspect ", "verify ", "branches ", "log ", "diff ", "export ", "snapshot ", "compact ", "derived rebuild", "derived clean", "sync status", "sync push", "sync pull", "index build", "index clean", "https://github.com/mayahiro/aether-go/blob/main/docs/ai/CLI.md#aetherctl")
	containsAll(t, ctl.help(t, "help", "inspect"), "chunk_index")
	containsAll(t, ctl.help(t, "help", "sync", "pull"), "gs://bucket/prefix", "STORAGE_EMULATOR_HOST", "Cloud Run")
	for _, action := range []string{"status", "push", "pull"} {
		containsAll(t, ctl.help(t, "sync", action, "-h"), "--allow-insecure-http", "HTTPS by default", "invalid for gs://")
	}
	path := filepath.Join(t.TempDir(), "absent")
	if ctl.help(t, "verify", path, "--help") != ctl.help(t, "help", "verify") ||
		ctl.help(t, "verify", "--strict", path, "--help") != ctl.help(t, "help", "verify") ||
		ctl.help(t, "sync", "pull", path, "-h") != ctl.help(t, "help", "sync", "pull") {
		t.Fatal("help after flags and database")
	}
	for _, tc := range []struct {
		args  []string
		topic string
	}{
		{nil, ""}, {[]string{"help", "nope"}, ""}, {[]string{"help", "sync", "nope"}, " sync"},
		{[]string{"sync"}, " sync"},
		{[]string{"verify", "--wrong", path}, " verify"}, {[]string{"sync", "pull", path}, " sync pull"},
		{[]string{"sync", "pull", "--remote", "s3://bucket", "--concurrency=-1", path}, " sync pull"},
		{[]string{"sync", "push", "--remote", "s3://bucket", "--concurrency=-1", path}, " sync push"},
		{[]string{"sync", "status", "--concurrency=1", path}, " sync status"},
		{[]string{"sync", "push", "--preserve-history-boundaries", path}, " sync push"},
		{[]string{"sync", "status", "--preserve-history-boundaries", path}, " sync status"},
		{[]string{"compact", "--keep-all", "--keep-last", "0", path}, " compact"},
		{[]string{"compact", "--keep-all", "--keep-duration", "0s", path}, " compact"},
	} {
		out, stderr := ctl.run(t, 2, tc.args...)
		hint := "see: aetherctl help" + tc.topic
		if out != "" || !strings.HasSuffix(strings.TrimSpace(stderr), hint) {
			t.Fatal(tc.args, out, stderr)
		}
		if len(tc.args) == 0 {
			containsAll(t, stderr, "expected a command and database path")
		} else {
			out, stderr = ctl.run(t, 2, append(slices.Clone(tc.args), "--json")...)
			var envelope struct {
				Error struct{ Kind, Message string }
			}
			if err := json.Unmarshal([]byte(out), &envelope); err != nil || stderr != "" || envelope.Error.Kind != "arguments" || !strings.HasSuffix(envelope.Error.Message, hint) {
				t.Fatal(tc.args, out, stderr, err)
			}
		}
	}
	if files, err := os.ReadDir(filepath.Dir(path)); err != nil || len(files) != 0 {
		t.Fatal("help created files", files, err)
	}
	out, stderr := ctl.run(t, 2, "verify", "--wrong", "--json=true", path)
	if stderr != "" || !json.Valid([]byte(out)) {
		t.Fatal(out, stderr)
	}
}

func TestHelpTokensAsData(t *testing.T) {
	path, _ := seed(t)
	db, err := a.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(db.Branch("-h", "main"), db.Close()); err != nil {
		t.Fatal(err)
	}
	t.Chdir(filepath.Dir(path))
	if err := os.Link(path, "--help"); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"log", "--json", "--branch", "-h", path},
		{"verify", "--json", "--", "--help"},
		{"export", "--json", "--table", "Order", "--out", "-h", path},
	} {
		var out bytes.Buffer
		if code := Run(t.Context(), args, &out, &out); code != 0 || !json.Valid(out.Bytes()) || !strings.Contains(out.String(), `"ok":true`) {
			t.Fatal(args, code, out.String())
		}
	}
	if x, err := parse([]string{"inspect", "--at", "--help", path}); err != nil || x.help || x.at != "--help" {
		t.Fatal(x, err)
	}
}

func TestGeneratorAndFuseHelpProcesses(t *testing.T) {
	gen := buildCLI(t, "aether-gen")
	fuse := buildCLI(t, "aether-fuse")
	for _, args := range []string{"help", "-h", "--help"} {
		containsAll(t, gen.help(t, args), "--in", "--out", "--lock", "--ir", "--check", "--allow-search-change",
			"go_plural", "primary_key", "bool", "int64", "uint64", "float64", "timestamp_ns", "bytes", "string", "hash32",
			"MigrateSchema", "RegisterSchema", "Put<T>", "Delete<T>", "Get<T>", "Get<T>Tx", "<T>View.Copy()", "<Plural>(snap)", "<Plural>Tx(tx)",
			"Diff<Plural>", "Diff<Plural>Branches", "0 generated", "1 input", "2 invalid", "//go:generate", "schema.lock.json",
			"https://github.com/mayahiro/aether-go/blob/main/docs/ai/CLI.md#aether-gen")
		containsAll(t, fuse.help(t, args), "go build -toolexec", "go test -race -toolexec", "AETHER_FUSE_DUMP=1",
			"-aether-fuse-dump", "FusedWhere", "AllowFullScan()", "unconditionally", "Copy()", "RegisterSchema", "SyncToDisk", "MatchFTS", "NearVector", "dimension", "exit code",
			"https://github.com/mayahiro/aether-go/blob/main/docs/ai/CLI.md#aether-fuse")
	}
	for _, args := range [][]string{nil, {"--in", "input.json"}, {"--nope"}, {"--in", "in", "--out", "out", "extra"}} {
		out, stderr := gen.run(t, 2, args...)
		if out != "" || !strings.HasSuffix(strings.TrimSpace(stderr), "see: aether-gen --help") {
			t.Fatal(args, out, stderr)
		}
	}
	out, stderr := fuse.run(t, 2)
	if out != "" || !strings.HasSuffix(strings.TrimSpace(stderr), "see: aether-fuse --help") {
		t.Fatal(out, stderr)
	}
}
