package bridge

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/youthlin/lark-acp-bridge/internal/acp"
	"github.com/youthlin/lark-acp-bridge/internal/config"
	"github.com/youthlin/lark-acp-bridge/internal/feishu"
)

func TestWikiAgentNameForSource(t *testing.T) {
	if got := wikiAgentNameForSource(config.WikiConfig{}, "traex"); got != "traex" {
		t.Fatalf("wikiAgentNameForSource(empty) = %q, want source agent", got)
	}
	if got := wikiAgentNameForSource(config.WikiConfig{Agent: "dsh"}, "traex"); got != "dsh" {
		t.Fatalf("wikiAgentNameForSource(override) = %q, want dsh", got)
	}
}

func TestWikiAgentCommandPersistsUnifiedAgentAndClearsModelOnSwitch(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Default()
	cfg.Bots[0].ID = "bot-a"
	cfg.Bots[0].Workspace = workspace
	cfg.Bots[0].Wiki = config.WikiConfig{Agent: "dsh", Model: `["provider1","ep-old"]`}
	configPath := filepath.Join(t.TempDir(), "config.json")
	data, err := json.Marshal(map[string]any{"bots": []map[string]any{{
		"id":        "bot-a",
		"workspace": workspace,
		"wiki":      cfg.Bots[0].Wiki,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	svc := newTestService(cfg, NewSessionStore(filepath.Join(workspace, ".local", "sessions.json"))).WithConfigPath(configPath)
	msg := feishu.Message{BotID: "bot-a", SenderID: testOwnerOpenID, ChatID: "oc_chat"}

	reply := svc.handleWikiCommand(context.Background(), "/wiki agent traex", msg)
	if !strings.Contains(reply, "已设置统一 wiki agent：traex") {
		t.Fatalf("reply = %q, want agent updated", reply)
	}
	got := svc.wikiConfigForBot("bot-a")
	if got.Agent != "traex" || got.Model != "" {
		t.Fatalf("wiki config = %+v, want traex and cleared model", got)
	}
	onDisk, err := config.Load(configPath)
	if err != nil {
		t.Fatalf("Load(config) error = %v", err)
	}
	if onDisk.Bots[0].Wiki != got {
		t.Fatalf("disk wiki = %+v, want %+v", onDisk.Bots[0].Wiki, got)
	}

	reply = svc.handleWikiCommand(context.Background(), "/wiki agent missing", msg)
	if !strings.Contains(reply, "未找到 agent") {
		t.Fatalf("reply = %q, want unknown agent rejection", reply)
	}
	if got := svc.wikiConfigForBot("bot-a"); got.Agent != "traex" {
		t.Fatalf("agent changed after invalid command: %+v", got)
	}

	reply = svc.handleWikiCommand(context.Background(), "/wiki agent auto", msg)
	if !strings.Contains(reply, "恢复为跟随来源") {
		t.Fatalf("reply = %q, want reset", reply)
	}
	if got := svc.wikiConfigForBot("bot-a"); got.Agent != "" || got.Model != "" {
		t.Fatalf("wiki config after auto = %+v, want empty", got)
	}
}

func TestWikiModelCommandSetsCompanionAndPersistsStableValue(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Default()
	cfg.Bots[0].ID = "bot-a"
	cfg.Bots[0].Workspace = workspace
	cfg.Bots[0].Trace = config.TraceConfig{Enabled: true, RetentionDays: 7}
	cfg.Bots[0].Wiki = config.WikiConfig{Agent: "dsh"}
	cfg.AgentList = append(cfg.AgentList, config.NamedAgentConfig{Name: "dsh", AgentConfig: config.AgentConfig{Command: "dsh"}})
	configPath := filepath.Join(t.TempDir(), "config.json")
	data, err := json.Marshal(map[string]any{"bots": []map[string]any{{"id": "bot-a", "workspace": workspace}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	store := NewSessionStore(filepath.Join(workspace, ".local", "sessions.json"))
	svc := newTestService(cfg, store).WithConfigPath(configPath)
	runtime := &fakeRuntime{promptReply: "NoReply"}
	svc.setRuntime(runtime)
	coordinator := svc.wikiCoordinator("bot-a")
	if coordinator == nil {
		t.Fatal("wiki coordinator = nil")
	}
	oldValue := `["deepseek-official","deepseek-v4-flash"]`
	evoValue := `["provider1","ep-model"]`
	if err := coordinator.state.update(func(state *wikiState) {
		state.Companions["dsh"] = wikiCompanionState{
			AgentName:    "dsh",
			ACPSessionID: "acp-wiki-dsh",
			ConfigOptions: []acp.SessionConfigOption{{
				ID: "model", Category: "model", Type: "select", CurrentValue: oldValue,
				Options: []acp.SessionConfigOptionValue{
					{Value: oldValue, Name: "deepseek-v4-flash"},
					{Value: evoValue, Name: "evo"},
				},
			}},
		}
	}); err != nil {
		t.Fatal(err)
	}
	msg := feishu.Message{BotID: "bot-a", SenderID: testOwnerOpenID, ChatID: "oc_chat"}

	reply := svc.handleWikiCommand(context.Background(), "/wiki model evo", msg)
	if !strings.Contains(reply, "已设置 wiki model") || !strings.Contains(reply, evoValue) {
		t.Fatalf("reply = %q, want evo stable value", reply)
	}
	if got := svc.wikiConfigForBot("bot-a").Model; got != evoValue {
		t.Fatalf("persisted wiki model = %q, want %q", got, evoValue)
	}
	if len(runtime.configCalls) != 1 {
		t.Fatalf("config calls = %+v, want one", runtime.configCalls)
	}
	call := runtime.configCalls[0]
	if call.Runtime.Scope != runtimeScopeWikiCompanion || call.Session.AgentName != "dsh" || call.Session.ACPSessionID != "acp-wiki-dsh" {
		t.Fatalf("config call = %+v, want dsh wiki companion runtime", call)
	}
	if call.ConfigID != "model" || call.Value != evoValue {
		t.Fatalf("config call = %+v, want model=%s", call, evoValue)
	}
	companion := coordinator.state.snapshot().Companions["dsh"]
	if got := currentModelDisplay(Session{ConfigOptions: companion.ConfigOptions}); got != evoValue {
		t.Fatalf("companion current model = %q, want %q", got, evoValue)
	}

	reply = svc.handleWikiCommand(context.Background(), "/wiki model auto", msg)
	if !strings.Contains(reply, "已清除统一 wiki model") {
		t.Fatalf("reply = %q, want model override cleared", reply)
	}
	if got := svc.wikiConfigForBot("bot-a").Model; got != "" {
		t.Fatalf("wiki model after auto = %q, want empty", got)
	}
	if len(runtime.configCalls) != 1 {
		t.Fatalf("auto reset should not call ACP, config calls = %d", len(runtime.configCalls))
	}
}

func TestWikiCompanionAppliesConfiguredModelOnlyWhenChanged(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Default()
	cfg.Bots[0].ID = "bot-a"
	cfg.Bots[0].Workspace = workspace
	cfg.Bots[0].Trace = config.TraceConfig{Enabled: true, RetentionDays: 7}
	cfg.Bots[0].Wiki = config.WikiConfig{Agent: "dsh", Model: "evo-value"}
	cfg.AgentList = append(cfg.AgentList, config.NamedAgentConfig{Name: "dsh", AgentConfig: config.AgentConfig{Command: "dsh"}})
	svc := newTestService(cfg, NewSessionStore(filepath.Join(workspace, ".local", "sessions.json")))
	runtime := &fakeRuntime{promptReply: "NoReply"}
	svc.setRuntime(runtime)
	coordinator := svc.wikiCoordinator("bot-a")
	oldValue := "old-model"
	if err := coordinator.state.update(func(state *wikiState) {
		state.Companions["dsh"] = wikiCompanionState{
			AgentName: "dsh", ACPSessionID: "acp-wiki-dsh",
			ConfigOptions: []acp.SessionConfigOption{{
				ID: "model", Category: "model", Type: "select", CurrentValue: oldValue,
				Options: []acp.SessionConfigOptionValue{{Value: oldValue, Name: "old"}, {Value: "evo-value", Name: "evo"}},
			}},
		}
	}); err != nil {
		t.Fatal(err)
	}
	source := Session{Key: normalizeSessionKey(imSessionKey("bot-a", "oc_chat", "")), AgentName: "traex", ACPSessionID: "acp-source"}
	job := wikiJob{SourceSessionID: "acp-source", AgentName: "dsh"}

	for i := 0; i < 2; i++ {
		if _, err := coordinator.runCompanionPrompt(context.Background(), source, job, filepath.Join(workspace, "source.jsonl")); err != nil {
			t.Fatalf("runCompanionPrompt() run %d error = %v", i+1, err)
		}
	}
	if len(runtime.configCalls) != 1 {
		t.Fatalf("config calls = %d, want only one model update: %+v", len(runtime.configCalls), runtime.configCalls)
	}
	if len(runtime.wikiRuntimeCalls) != 2 {
		t.Fatalf("wiki prompt calls = %d, want 2", len(runtime.wikiRuntimeCalls))
	}
	for _, call := range runtime.wikiRuntimeCalls {
		if got := currentModelDisplay(call.Session); got != "evo-value" {
			t.Fatalf("prompt session model = %q, want evo-value", got)
		}
	}
}

func TestWikiModelCommandRequiresUnifiedAgent(t *testing.T) {
	workspace := t.TempDir()
	store := NewSessionStore(filepath.Join(workspace, ".local", "sessions.json"))
	svc := newTestService(config.Default(), store)
	msg := feishu.Message{BotID: "bot-a", SenderID: testOwnerOpenID}
	reply := svc.handleWikiCommand(context.Background(), "/wiki model evo", msg)
	if !strings.Contains(reply, "请先执行 /wiki agent") {
		t.Fatalf("reply = %q, want unified agent requirement", reply)
	}
}
