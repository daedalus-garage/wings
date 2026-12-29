package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/daedalus-garage/wings/internal/config"
	"github.com/daedalus-garage/wings/internal/metricsrelay"
)

// statusRoot serves a decoded /status summary: every managed wire's pool at
// live > 0 answers live, any managed wire at live == 0 answers dry.
func statusRoot(t *testing.T, body string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			t.Errorf("status path = %q, want /status", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
}

func TestRelayPoolLivenessActivityReadsStatus(t *testing.T) {
	t.Run("a decoded status with every managed wire live answers live", func(t *testing.T) {
		server := statusRoot(t, `{"pools":{"openai":{"live":2},"anthropic":{"live":1}}}`)
		defer server.Close()
		t.Setenv(config.MetricsRelayAnthropicEnv, server.URL)
		t.Setenv(config.MetricsRelayOpenAIEnv, server.URL)
		t.Setenv(config.ManagedWiresEnv, "openai,anthropic")

		got, err := RelayPoolLivenessActivity(context.Background())
		if err != nil {
			t.Fatalf("RelayPoolLivenessActivity: %v", err)
		}
		if got != RelayPoolLive {
			t.Fatalf("RelayPoolLivenessActivity = %q, want %q", got, RelayPoolLive)
		}
	})

	t.Run("a decoded status with a managed wire at live zero answers dry", func(t *testing.T) {
		server := statusRoot(t, `{"pools":{"openai":{"live":0},"anthropic":{"live":3}}}`)
		defer server.Close()
		t.Setenv(config.MetricsRelayAnthropicEnv, server.URL)
		t.Setenv(config.MetricsRelayOpenAIEnv, server.URL)
		t.Setenv(config.ManagedWiresEnv, "openai,anthropic")

		got, err := RelayPoolLivenessActivity(context.Background())
		if err != nil {
			t.Fatalf("RelayPoolLivenessActivity: %v", err)
		}
		if got != RelayPoolDry {
			t.Fatalf("RelayPoolLivenessActivity = %q, want %q", got, RelayPoolDry)
		}
	})

	t.Run("an unenrolled worker answers unknown with relay roots present", func(t *testing.T) {
		server := statusRoot(t, `{"pools":{"openai":{"live":2}}}`)
		defer server.Close()
		t.Setenv(config.MetricsRelayAnthropicEnv, server.URL)
		t.Setenv(config.MetricsRelayOpenAIEnv, server.URL)
		t.Setenv(config.ManagedWiresEnv, "")

		got, err := RelayPoolLivenessActivity(context.Background())
		if err != nil {
			t.Fatalf("RelayPoolLivenessActivity: %v", err)
		}
		if got != RelayPoolUnknown {
			t.Fatalf("RelayPoolLivenessActivity = %q, want %q — an unenrolled worker is unknown, never dry", got, RelayPoolUnknown)
		}
	})

	t.Run("an unenrolled worker answers unknown with no relay roots", func(t *testing.T) {
		t.Setenv(config.MetricsRelayAnthropicEnv, "")
		t.Setenv(config.MetricsRelayOpenAIEnv, "")
		t.Setenv(config.ManagedWiresEnv, "openai")

		got, err := RelayPoolLivenessActivity(context.Background())
		if err != nil {
			t.Fatalf("RelayPoolLivenessActivity: %v", err)
		}
		if got != RelayPoolUnknown {
			t.Fatalf("RelayPoolLivenessActivity = %q, want %q — no root answering is unknown, never dry", got, RelayPoolUnknown)
		}
	})

	t.Run("an unreachable relay answers unknown", func(t *testing.T) {
		t.Setenv(config.MetricsRelayAnthropicEnv, "http://127.0.0.1:1/status")
		t.Setenv(config.MetricsRelayOpenAIEnv, "")
		t.Setenv(config.ManagedWiresEnv, "openai")

		got, err := RelayPoolLivenessActivity(context.Background())
		if err != nil {
			t.Fatalf("RelayPoolLivenessActivity: %v", err)
		}
		if got != RelayPoolUnknown {
			t.Fatalf("RelayPoolLivenessActivity = %q, want %q — an unreachable relay is unknown, never dry", got, RelayPoolUnknown)
		}
	})

	t.Run("a non-200 relay answers unknown", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"pools":{"openai":{"live":2}}}`))
		}))
		defer server.Close()
		t.Setenv(config.MetricsRelayAnthropicEnv, "")
		t.Setenv(config.MetricsRelayOpenAIEnv, server.URL)
		t.Setenv(config.ManagedWiresEnv, "openai")

		got, err := RelayPoolLivenessActivity(context.Background())
		if err != nil {
			t.Fatalf("RelayPoolLivenessActivity: %v", err)
		}
		if got != RelayPoolUnknown {
			t.Fatalf("RelayPoolLivenessActivity = %q, want %q — a non-200 /status is unknown, never dry", got, RelayPoolUnknown)
		}
	})

	t.Run("malformed JSON answers unknown", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`not json`))
		}))
		defer server.Close()
		t.Setenv(config.MetricsRelayAnthropicEnv, "")
		t.Setenv(config.MetricsRelayOpenAIEnv, server.URL)
		t.Setenv(config.ManagedWiresEnv, "openai")

		got, err := RelayPoolLivenessActivity(context.Background())
		if err != nil {
			t.Fatalf("RelayPoolLivenessActivity: %v", err)
		}
		if got != RelayPoolUnknown {
			t.Fatalf("RelayPoolLivenessActivity = %q, want %q — undecodable /status is unknown, never dry", got, RelayPoolUnknown)
		}
	})
}

// metricsRoundBaseEnv is the environment a metrics-enabled worker hands a
// round: the provider settings, the worker's name, and the relay roots the
// worker exported at boot, plus the registration token.
func metricsRoundBaseEnv() []string {
	return []string{
		"ANTHROPIC_BASE_URL=https://primary.example",
		"ANTHROPIC_API_KEY=sk-primary",
		"OPENAI_BASE_URL=https://oai.example/v1",
		"OPENAI_API_BASE=https://oai.example/v1",
		"OPENAI_API_KEY=sk-oai",
		"WINGS_WORKER_NAME=w-metrics",
		config.MetricsRelayAnthropicEnv + "=http://127.0.0.1:7778",
		config.MetricsRelayOpenAIEnv + "=http://127.0.0.1:7778",
		config.MetricsRelayTokenEnv + "=regtok",
	}
}

// keyedRoundEnv runs fn inside a real activity context — the synthetic
// attribution key needs the SDK's identity (activity.GetInfo panics
// outside one, and the "" that the recover leaves is the unkeyed round's
// contract, pinned separately) — and returns the env slice it built.
func keyedRoundEnv(t *testing.T, fn func(ctx context.Context) []string) []string {
	t.Helper()
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestActivityEnvironment()
	probe := func(ctx context.Context) ([]string, error) { return fn(ctx), nil }
	env.RegisterActivity(probe)
	v, err := env.ExecuteActivity(probe)
	if err != nil {
		t.Fatalf("activity environment: %v", err)
	}
	var got []string
	if err := v.Get(&got); err != nil {
		t.Fatalf("decode env: %v", err)
	}
	return got
}

// activityIdentity returns the running activity's workflow and activity
// ids — the parts the attribution key encodes — for building expectations.
func activityIdentity(ctx context.Context) (workflowID, activityID string) {
	info := activity.GetInfo(ctx)
	return info.WorkflowExecution.ID, info.ActivityID
}

// TestMetricsRelayEnvNoOps pins the off switches: without a relay root the
// staging is a no-op whatever else the env carries (metrics disabled, or
// an endpoint override removed the vars upstream), and with a root but no
// worker name there is no registry segment to stage under, so the round
// stays on its direct provider path.
func TestMetricsRelayEnvNoOps(t *testing.T) {
	base := reviewerRoundBaseEnv()

	t.Run("no relay roots", func(t *testing.T) {
		env := append(base,
			"WINGS_WORKER_NAME=w",
			config.MetricsRelayTokenEnv+"=regtok")
		if got := metricsRelayEnv(context.Background(), slices.Clone(env), RoleDev); !slices.Equal(got, env) {
			t.Errorf("metricsRelayEnv without relay roots rewired the env: %v", got)
		}
	})

	t.Run("no worker name", func(t *testing.T) {
		env := append(base,
			config.MetricsRelayAnthropicEnv+"=http://127.0.0.1:7778",
			config.MetricsRelayOpenAIEnv+"=http://127.0.0.1:7778")
		if got := metricsRelayEnv(context.Background(), slices.Clone(env), RoleDev); !slices.Equal(got, env) {
			t.Errorf("metricsRelayEnv without a worker name rewired the env: %v", got)
		}
	})
}

// TestMetricsRelayEnvStagesUnkeyed pins the unkeyed round (no activity
// identity — tests, or identity-less contexts): the base URLs are
// rewritten onto the staged path on both wires, OPENAI_API_BASE rides the
// same value, and every credential is left exactly as the round carried
// it — an absent key stays absent, never minted.
func TestMetricsRelayEnvStagesUnkeyed(t *testing.T) {
	t.Run("both wires staged, credentials untouched", func(t *testing.T) {
		env := metricsRelayEnv(context.Background(), metricsRoundBaseEnv(), RoleDev)

		wantAnthropic := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireAnthropic, "https://primary.example")
		if got := envValue(env, "ANTHROPIC_BASE_URL"); got != wantAnthropic {
			t.Errorf("ANTHROPIC_BASE_URL = %q, want staged %q", got, wantAnthropic)
		}
		if got := envValue(env, "ANTHROPIC_API_KEY"); got != "sk-primary" {
			t.Errorf("ANTHROPIC_API_KEY = %q, want the round's own untouched", got)
		}
		wantOpenAI := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireOpenAI, "https://oai.example/v1")
		for _, name := range []string{"OPENAI_BASE_URL", "OPENAI_API_BASE"} {
			if got := envValue(env, name); got != wantOpenAI {
				t.Errorf("%s = %q, want staged %q", name, got, wantOpenAI)
			}
		}
		if got := envValue(env, "OPENAI_API_KEY"); got != "sk-oai" {
			t.Errorf("OPENAI_API_KEY = %q, want the round's own untouched", got)
		}
	})

	t.Run("API_BASE-only openai form stages too", func(t *testing.T) {
		env := metricsRoundBaseEnv()
		env = setEnvVar(env, "OPENAI_BASE_URL", "")
		env = removeEnvVar(env, "OPENAI_BASE_URL")
		env = removeEnvVar(env, "OPENAI_API_BASE")
		env = append(env, "OPENAI_API_BASE=https://legacy.example/v1")

		got := metricsRelayEnv(context.Background(), env, RoleDev)
		want := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireOpenAI, "https://legacy.example/v1")
		if got := envValue(got, "OPENAI_API_BASE"); got != want {
			t.Errorf("OPENAI_API_BASE = %q, want staged %q", got, want)
		}
		if slices.Contains(got, "OPENAI_BASE_URL=") {
			t.Errorf("OPENAI_BASE_URL minted for an API_BASE-only env: %v", got)
		}
	})

	t.Run("keyless round stays keyless", func(t *testing.T) {
		env := metricsRoundBaseEnv()
		env = removeEnvVar(env, "ANTHROPIC_API_KEY")
		env = removeEnvVar(env, "OPENAI_API_KEY")

		got := metricsRelayEnv(context.Background(), env, RoleDev)
		for _, name := range []string{"ANTHROPIC_API_KEY", "OPENAI_API_KEY"} {
			if slices.ContainsFunc(got, func(kv string) bool { return strings.HasPrefix(kv, name+"=") }) {
				t.Errorf("%s minted for a keyless round: %v", name, got)
			}
		}
	})
}

// TestMetricsRelayEnvStagesKeyed pins the keyed round: with the activity
// identity and the registration token present, the credential slot carries
// the synthetic attribution key with the token as its -rk- tail — the
// worker's attribution encoding the relay parses for the ledger and gates
// key restoration on. The token absent stages the bare shape (a
// pre-token daemon registers nothing restorable anyway).
func TestMetricsRelayEnvStagesKeyed(t *testing.T) {
	wantKey := func(t *testing.T, env []string, role SessionRole, token string) {
		t.Helper()
		if got := envValue(env, "ANTHROPIC_API_KEY"); !strings.HasPrefix(got, "task-") ||
			!strings.Contains(got, "-role-"+string(role)+"-round-") || !strings.HasSuffix(got, token) {
			t.Errorf("ANTHROPIC_API_KEY = %q, want the synthetic task/role/round shape with the %q tail", got, token)
		}
	}

	t.Run("token stages the -rk- tail", func(t *testing.T) {
		env := keyedRoundEnv(t, func(ctx context.Context) []string {
			identity := metricsAttributionKey(ctx, RoleDev)
			env := metricsRelayEnv(ctx, metricsRoundBaseEnv(), RoleDev)
			return append(env, "WINGS_TEST_ATTRIBUTION="+identity)
		})
		// The expectation is built from the same activity identity the
		// staging read: task-<workflow>-role-dev-round-<activity>-rk-<tok>.
		identity := envValue(env, "WINGS_TEST_ATTRIBUTION")
		if identity == "" {
			t.Fatal("no attribution key built inside the activity context")
		}
		if got := envValue(env, "ANTHROPIC_API_KEY"); got != identity+"-rk-regtok" {
			t.Errorf("ANTHROPIC_API_KEY = %q, want the attribution key %q with the registration token as its -rk- tail", got, identity)
		}
		wantKey(t, env, RoleDev, "-rk-regtok")
		if got := envValue(env, "OPENAI_API_KEY"); !strings.HasSuffix(got, "-rk-regtok") {
			t.Errorf("OPENAI_API_KEY = %q, want the same synthetic key with the token tail", got)
		}
	})

	t.Run("no token stages the bare shape", func(t *testing.T) {
		base := metricsRoundBaseEnv()
		base = removeEnvVar(base, config.MetricsRelayTokenEnv)
		env := keyedRoundEnv(t, func(ctx context.Context) []string {
			return metricsRelayEnv(ctx, base, RoleTest)
		})
		wantKey(t, env, RoleTest, "")
		if got := envValue(env, "ANTHROPIC_API_KEY"); strings.Contains(got, "-rk-") {
			t.Errorf("ANTHROPIC_API_KEY = %q, want no -rk- tail without a registration token", got)
		}
	})

	t.Run("empty role attributes as none", func(t *testing.T) {
		env := keyedRoundEnv(t, func(ctx context.Context) []string {
			return append(metricsRelayEnv(ctx, metricsRoundBaseEnv(), ""),
				"WINGS_TEST_ATTRIBUTION="+metricsAttributionKey(ctx, ""))
		})
		identity := envValue(env, "WINGS_TEST_ATTRIBUTION")
		if !strings.Contains(identity, "-role-none-round-") {
			t.Errorf("attribution key %q, want the empty role named none", identity)
		}
		if got := envValue(env, "ANTHROPIC_API_KEY"); got != identity+"-rk-regtok" {
			t.Errorf("ANTHROPIC_API_KEY = %q, want the none-role key with the token tail", got)
		}
	})
}

// TestMetricsAttributionKey pins the key's shape at its source: the
// workflow id scrubbed of the parse anchors, the role part, the activity
// id as the round number, and the workflow's run id as the -run- segment —
// the anchors metricsrelay's parseAttribution splits on. Outside an
// activity context there is no identity, and the key is "" — the unkeyed
// round's staging.
func TestMetricsAttributionKey(t *testing.T) {
	if got := metricsAttributionKey(context.Background(), RoleDev); got != "" {
		t.Errorf("metricsAttributionKey(outside an activity) = %q, want empty (unkeyed round)", got)
	}

	keyedRoundEnv(t, func(ctx context.Context) []string {
		workflowID, activityID := activityIdentity(ctx)
		_, runID := taskLogIdentity(ctx)
		want := "task-" + strings.NewReplacer("-role-", "_role_", "-round-", "_round_").Replace(workflowID) +
			"-role-dev-round-" + activityID + "-run-" + runID
		if got := metricsAttributionKey(ctx, RoleDev); got != want {
			t.Errorf("metricsAttributionKey = %q, want %q (task-<workflow>-role-dev-round-<activity>-run-<run>)", got, want)
		}
		return nil
	})
}

// TestRunJailedMetricsStaging pins the wiring seam: a round launched with
// the relay roots and the worker name in its environment dials the staged
// path, not its provider — metricsRelayEnv runs in runJailedRoundFolders
// after reviewerEnv, before anything reads the env — and an unkeyed round
// keeps its own credentials. Without the roots the round dials its
// provider exactly as before.
func TestRunJailedMetricsStaging(t *testing.T) {
	t.Setenv("WINGS_AGENT", "claude")
	t.Setenv("ANTHROPIC_BASE_URL", "https://primary.example")
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	t.Setenv("OPENAI_BASE_URL", "https://oai.example/v1")
	t.Setenv("WINGS_WORKER_NAME", "w-metrics")
	t.Setenv(config.MetricsRelayAnthropicEnv, "http://127.0.0.1:7778")
	t.Setenv(config.MetricsRelayOpenAIEnv, "http://127.0.0.1:7778")

	log := newStubLog(t)
	stubBin(t, "ai-jail", "exit 0")

	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "fix the bug",
	}); err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	env := calls[0].Env
	wantAnthropic := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireAnthropic, "https://primary.example")
	if got := env["ANTHROPIC_BASE_URL"]; got != wantAnthropic {
		t.Errorf("round env ANTHROPIC_BASE_URL = %q, want staged %q", got, wantAnthropic)
	}
	wantOpenAI := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireOpenAI, "https://oai.example/v1")
	if got := env["OPENAI_BASE_URL"]; got != wantOpenAI {
		t.Errorf("round env OPENAI_BASE_URL = %q, want staged %q", got, wantOpenAI)
	}
	if got := env["ANTHROPIC_API_KEY"]; got != "sk-primary" {
		t.Errorf("round env ANTHROPIC_API_KEY = %q, want the unkeyed round's own untouched", got)
	}
}

// TestMetricsRelayEnvStagesManagedWire pins the managed wire's staging
// (config managed_key): the base URL is constructed from the relay root
// alone — no upstream path prefix to preserve, the serving pool entry's
// origin carries whatever path the CLI appends — and the synthetic
// attribution key installs even into an empty credential slot, since no
// local real key exists to displace and the relay refuses an unkeyed
// managed round. The identity-less corner (no activity context — tests)
// stays unstaged entirely: the round rides ambient rather than a guaranteed
// relay refusal. A wire that enrolls nothing keeps the legacy staging, so
// one managed wire never disturbs its neighbor.
func TestMetricsRelayEnvStagesManagedWire(t *testing.T) {
	wantManagedBase := metricsrelay.StagedManagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireAnthropic)

	t.Run("a keyed managed round stages the root-alone base and mints the key into the empty slot", func(t *testing.T) {
		env := metricsRoundBaseEnv()
		env = removeEnvVar(env, "ANTHROPIC_API_KEY") // a managed section carries no key of its own
		env = append(env, config.ManagedWiresEnv+"=anthropic")

		got := keyedRoundEnv(t, func(ctx context.Context) []string {
			out := metricsRelayEnv(ctx, env, RoleDev)
			return append(out, "WINGS_TEST_ATTRIBUTION="+metricsAttributionKey(ctx, RoleDev))
		})
		if base := envValue(got, "ANTHROPIC_BASE_URL"); base != wantManagedBase {
			t.Errorf("ANTHROPIC_BASE_URL = %q, want the managed staged %q (no upstream path)", base, wantManagedBase)
		}
		identity := envValue(got, "WINGS_TEST_ATTRIBUTION")
		if identity == "" {
			t.Fatal("no attribution key built inside the activity context")
		}
		if gotKey := envValue(got, "ANTHROPIC_API_KEY"); gotKey != identity+"-rk-regtok" {
			t.Errorf("ANTHROPIC_API_KEY = %q, want the synthetic key %q minted into the empty slot with the token tail", gotKey, identity)
		}
	})

	t.Run("the identity-less corner stays unstaged", func(t *testing.T) {
		env := metricsRoundBaseEnv()
		env = removeEnvVar(env, "ANTHROPIC_API_KEY")
		env = removeEnvVar(env, "OPENAI_API_KEY")
		env = append(env, config.ManagedWiresEnv+"=anthropic,openai")

		got := metricsRelayEnv(context.Background(), append([]string(nil), env...), RoleDev)
		if !slices.Equal(got, env) {
			t.Errorf("an unkeyed managed round rewired the env: %v, want it riding ambient untouched", got)
		}
	})

	t.Run("the openai wire stages both URL vars from the root alone", func(t *testing.T) {
		env := metricsRoundBaseEnv()
		env = removeEnvVar(env, "OPENAI_API_KEY")
		// The relay root is a dead loopback port — both root vars carry
		// it, since one root serves both wires and the resolver reads the
		// anthropic var first: a live root would hand the round a serving
		// model, and the base env's root would dial the host's daemon.
		// This subtest pins the URL-var staging, and the model discovery
		// (Q1, 2026-12-22) rides the same root — the miss stages no model
		// and the pins below are untouched.
		env = setEnvVar(env, config.MetricsRelayAnthropicEnv, "http://127.0.0.1:1")
		env = setEnvVar(env, config.MetricsRelayOpenAIEnv, "http://127.0.0.1:1")
		env = append(env, config.ManagedWiresEnv+"=openai")

		got := keyedRoundEnv(t, func(ctx context.Context) []string {
			out := metricsRelayEnv(ctx, env, RoleDev)
			return append(out, "WINGS_TEST_ATTRIBUTION="+metricsAttributionKey(ctx, RoleDev))
		})
		wantOpenAI := metricsrelay.StagedManagedBase("http://127.0.0.1:1", "w-metrics", metricsrelay.WireOpenAI)
		for _, name := range []string{"OPENAI_BASE_URL", "OPENAI_API_BASE"} {
			if gotVal := envValue(got, name); gotVal != wantOpenAI {
				t.Errorf("%s = %q, want the managed staged %q (versions disagree on which they honor)", name, gotVal, wantOpenAI)
			}
		}
		identity := envValue(got, "WINGS_TEST_ATTRIBUTION")
		if gotKey := envValue(got, "OPENAI_API_KEY"); gotKey != identity+"-rk-regtok" {
			t.Errorf("OPENAI_API_KEY = %q, want the synthetic key minted into the empty slot", gotKey)
		}
	})

	t.Run("an unmanaged wire keeps the legacy staging beside a managed one", func(t *testing.T) {
		env := metricsRoundBaseEnv()
		env = append(env, config.ManagedWiresEnv+"=anthropic")

		got := keyedRoundEnv(t, func(ctx context.Context) []string {
			return metricsRelayEnv(ctx, env, RoleDev)
		})
		if base := envValue(got, "ANTHROPIC_BASE_URL"); base != wantManagedBase {
			t.Errorf("ANTHROPIC_BASE_URL = %q, want the managed staged %q", base, wantManagedBase)
		}
		wantOpenAI := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireOpenAI, "https://oai.example/v1")
		if base := envValue(got, "OPENAI_BASE_URL"); base != wantOpenAI {
			t.Errorf("OPENAI_BASE_URL = %q, want the legacy staged %q (the upstream path prefix preserved)", base, wantOpenAI)
		}
	})

	t.Run("the wire list parses with spaces and stays empty when unset", func(t *testing.T) {
		got := managedWiresOf([]string{config.ManagedWiresEnv + "=anthropic, openai"})
		if !got["anthropic"] || !got["openai"] || len(got) != 2 {
			t.Errorf("managedWiresOf = %v, want both wires", got)
		}
		if got := managedWiresOf([]string{"OTHER=x"}); len(got) != 0 {
			t.Errorf("managedWiresOf without the export = %v, want empty", got)
		}
	})
}

// startEntryInfoRelay binds a real relay with one pooled openai entry
// carrying models and one registered worker, returning the root URL — the
// entry-info surface's live half, which the staging's model discovery
// fetches through. The port comes from a listener this helper opens and
// closes (the relay's own is unexported), mirroring cmd/wings'
// startPoolRelay.
func startEntryInfoRelay(t *testing.T, models []string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pick a loopback port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatalf("free the picked port: %v", err)
	}
	s, err := metricsrelay.OpenStore(filepath.Join(t.TempDir(), "metrics.db"), 0)
	if err != nil {
		t.Fatalf("open the pool store: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	k := metricsrelay.ManagedKey{
		Alias: "k-entry", Wire: metricsrelay.WireOpenAI, URL: "http://127.0.0.1:9401",
		Key: "sk-entry", Models: models, Tier: 2, Enabled: true,
	}
	if err := s.PutKey(k); err != nil {
		t.Fatalf("PutKey: %v", err)
	}
	r, err := metricsrelay.Start(port, &metricsrelay.Ledger{}, metricsrelay.NewRegistry(time.Minute),
		metricsrelay.WithPool(metricsrelay.NewPool(s)))
	if err != nil {
		t.Fatalf("start the relay: %v", err)
	}
	t.Cleanup(func() { r.Close() })
	root := "http://127.0.0.1:" + strconv.Itoa(port)
	// The worker registers over the real /register endpoint — its
	// restoration token is what auth's the discovery GET.
	body, err := json.Marshal(map[string]any{
		"worker":    "w-metrics",
		"queue":     "q7",
		"upstreams": map[string]string{metricsrelay.WireOpenAI: "https://up.example"},
		"managed":   map[string]string{metricsrelay.WireOpenAI: "pool"},
		"token":     "regtok",
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(root+"/register", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("register status %d, want 204", resp.StatusCode)
	}
	return root
}

// managedOpenAIRoundEnv is the pooled openai round's env: the relay roots
// pointed at root, the worker's name and token riding, the openai wire
// managed, and no model in the slot unless the caller adds one.
func managedOpenAIRoundEnv(t *testing.T, root string, extra ...string) []string {
	t.Helper()
	env := metricsRoundBaseEnv()
	env = setEnvVar(env, config.MetricsRelayAnthropicEnv, root)
	env = setEnvVar(env, config.MetricsRelayOpenAIEnv, root)
	env = append(env, config.ManagedWiresEnv+"=openai")
	return append(env, extra...)
}

// TestMetricsRelayEnvResolvesPoolModel pins the pool-mode model source
// (Q1, 2026-12-22): a managed openai section stages no model of its own —
// when the config left the slot empty, the round stages the serving
// entry's first model, fetched worker-side from the relay's entry-info
// surface under the registration token. A config model never reaches the
// fetch and wins. A miss stages nothing and the provider staging's
// url-without-model refusal stays the loud backstop (the unmanaged
// refusals themselves are pinned unchanged in the provider tests).
func TestMetricsRelayEnvResolvesPoolModel(t *testing.T) {
	t.Run("an empty model slot stages the serving entry's first model", func(t *testing.T) {
		root := startEntryInfoRelay(t, []string{"glm-x", "glm-y"})
		env := managedOpenAIRoundEnv(t, root)

		got := keyedRoundEnv(t, func(ctx context.Context) []string {
			return metricsRelayEnv(ctx, env, RoleDev)
		})
		if model := envValue(got, "OPENAI_MODEL"); model != "glm-x" {
			t.Errorf("OPENAI_MODEL = %q, want the serving entry's first model staged", model)
		}
		wantBase := metricsrelay.StagedManagedBase(root, "w-metrics", metricsrelay.WireOpenAI)
		if base := envValue(got, "OPENAI_BASE_URL"); base != wantBase {
			t.Errorf("OPENAI_BASE_URL = %q, want the managed staged %q", base, wantBase)
		}
		// The acceptance face: the opencode round stages whole — no
		// url-without-model refusal, the discovered model riding -m.
		path, args, err := stageOpencodeProvider(got, gitRepo(t))
		if err != nil {
			t.Fatalf("stageOpencodeProvider: %v", err)
		}
		if path == "" || len(args) != 2 || args[1] != opencodeProviderID+"/glm-x" {
			t.Errorf("opencode staging = (%q, %v), want the discovered model in the -m flag", path, args)
		}
	})

	t.Run("a config model wins untouched", func(t *testing.T) {
		root := startEntryInfoRelay(t, []string{"glm-x"})
		env := managedOpenAIRoundEnv(t, root, "OPENAI_MODEL=cfg-model")

		got := keyedRoundEnv(t, func(ctx context.Context) []string {
			return metricsRelayEnv(ctx, env, RoleDev)
		})
		// The relay stands live carrying glm-x: the config model surviving
		// it is the proof the filled slot is never re-fetched.
		if model := envValue(got, "OPENAI_MODEL"); model != "cfg-model" {
			t.Errorf("OPENAI_MODEL = %q, want the config model kept", model)
		}
	})

	t.Run("a discovery miss stages nothing and the refusal stands", func(t *testing.T) {
		env := managedOpenAIRoundEnv(t, "http://127.0.0.1:1") // a dead root: the fetch fails fast

		got := keyedRoundEnv(t, func(ctx context.Context) []string {
			return metricsRelayEnv(ctx, env, RoleDev)
		})
		if model := envValue(got, "OPENAI_MODEL"); model != "" {
			t.Fatalf("OPENAI_MODEL = %q, want nothing staged off a dead relay", model)
		}
		wt := gitRepo(t)
		_, _, err := stageOpencodeProvider(got, wt)
		if err == nil || !strings.Contains(err.Error(), "without openai.model") {
			t.Errorf("opencode staging err = %v, want the url-without-model refusal standing", err)
		}
	})
}
