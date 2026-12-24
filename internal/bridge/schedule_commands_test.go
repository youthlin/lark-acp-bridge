package bridge

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/youthlin/lark-acp-bridge/internal/acp"
	"github.com/youthlin/lark-acp-bridge/internal/config"
	"github.com/youthlin/lark-acp-bridge/internal/feishu"
)

func TestHandleScheduleCommandAddListStatusPauseResumeDelete(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots: []config.BotConfig{{
			ID:           "bot-a",
			Workspace:    workspace,
			OwnerOpenIDs: []string{testOwnerOpenID},
		}},
		AgentList: []config.NamedAgentConfig{
			{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}},
		},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:            "bot-a",
		ChatID:           "oc_chat",
		ChatType:         "group",
		GroupMessageType: "thread",
		ThreadID:         "omt_thread",
		MessageID:        "om_schedule",
		SenderID:         testOwnerOpenID,
		Workspace:        workspace,
		Text:             "@智能助手 /schedule add @every 1h 生成日报",
		Mentions:         testBotMentions(),
	}

	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule add) error = %v", err)
	}
	if !strings.Contains(reply, "已创建定时任务：task-") || !strings.Contains(reply, "触发：@every 1h") || !strings.Contains(reply, "cwd："+cwd) {
		t.Fatalf("add reply = %q, want created task summary", reply)
	}
	store := svc.scheduledTaskStoreForBotID("bot-a")
	tasks := store.List()
	if len(tasks) != 1 {
		t.Fatalf("tasks = %+v, want one created task", tasks)
	}
	task := tasks[0]
	if !task.Enabled || task.Spec != "@every 1h" || task.AgentName != "traex" || task.Cwd != cwd || task.Prompt != "生成日报" {
		t.Fatalf("task = %+v, want persisted command fields", task)
	}
	if task.CreatorOpenID != testOwnerOpenID || task.CreatedFromChatID != "oc_chat" || task.CreatedFromThreadID != "omt_thread" || task.CreatedFromMessageID != "om_schedule" {
		t.Fatalf("task source = %+v, want IM origin", task)
	}
	if task.ResultSink.Type != "im" || task.ResultSink.ChatID != "oc_chat" || task.ResultSink.ThreadID != "" || task.ResultSink.MessageID != "" {
		t.Fatalf("task sink = %+v, want IM chat root result sink", task.ResultSink)
	}
	if got := svc.scheduledTaskJobCount(); got != 1 {
		t.Fatalf("scheduledTaskJobCount() = %d, want created task registered", got)
	}

	list := svc.handleScheduleCommand(context.Background(), "/schedule list", msg)
	if !strings.Contains(list, task.ID) || !strings.Contains(list, "[启用]") || !strings.Contains(list, "生成日报") {
		t.Fatalf("list reply = %q, want created task", list)
	}
	if !strings.Contains(list, missedSchedulePolicyText()) {
		t.Fatalf("list reply = %q, want missed schedule policy", list)
	}
	status := svc.handleScheduleCommand(context.Background(), "/schedule status "+task.ID, msg)
	if !strings.Contains(status, "定时任务："+task.ID) || !strings.Contains(status, "状态：启用") || !strings.Contains(status, "回传：IM oc_chat") || strings.Contains(status, "回传：IM oc_chat /") {
		t.Fatalf("status reply = %q, want task details", status)
	}
	if !strings.Contains(status, missedSchedulePolicyText()) {
		t.Fatalf("status reply = %q, want missed schedule policy", status)
	}

	pause := svc.handleScheduleCommand(context.Background(), "/schedule pause "+task.ID, msg)
	if pause != "已暂停定时任务："+task.ID {
		t.Fatalf("pause reply = %q", pause)
	}
	paused, _ := store.Get(task.ID)
	if paused.Enabled {
		t.Fatalf("paused task = %+v, want disabled", paused)
	}
	if got := svc.scheduledTaskJobCount(); got != 0 {
		t.Fatalf("scheduledTaskJobCount() = %d, want job stopped after pause", got)
	}

	resume := svc.handleScheduleCommand(context.Background(), "/schedule resume "+task.ID, msg)
	if resume != "已恢复定时任务："+task.ID {
		t.Fatalf("resume reply = %q", resume)
	}
	resumed, _ := store.Get(task.ID)
	if !resumed.Enabled {
		t.Fatalf("resumed task = %+v, want enabled", resumed)
	}
	if got := svc.scheduledTaskJobCount(); got != 1 {
		t.Fatalf("scheduledTaskJobCount() = %d, want job registered after resume", got)
	}

	deleted := svc.handleScheduleCommand(context.Background(), "/schedule delete "+task.ID, msg)
	if deleted != "已删除定时任务："+task.ID {
		t.Fatalf("delete reply = %q", deleted)
	}
	if _, ok := store.Get(task.ID); ok {
		t.Fatal("deleted task still exists")
	}
	if got := svc.scheduledTaskJobCount(); got != 0 {
		t.Fatalf("scheduledTaskJobCount() = %d, want job stopped after delete", got)
	}
}

func TestScheduleOutputsExposeMissedRunPolicy(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: t.TempDir()}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
	}
	for name, text := range map[string]string{
		"usage":      scheduleCommandUsage(),
		"empty list": svc.handleScheduleCommand(context.Background(), "/schedule list", msg),
	} {
		if !strings.Contains(text, missedSchedulePolicyText()) {
			t.Fatalf("%s output = %q, want missed schedule policy", name, text)
		}
	}
}

func TestScheduleListAndStatusPreserveImageExampleInPrompt(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Config{Bots: []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}}}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	store := svc.scheduledTaskStoreForBotID("bot-a")
	task := ScheduledTask{
		ID:        "task-image-example",
		BotID:     "bot-a",
		Enabled:   false,
		Spec:      "0 7 * * *",
		AgentName: "traex",
		Cwd:       workspace,
		Prompt:    "只展示示例 ![](/path/to/img)，不要上传。",
	}
	if _, err := store.Upsert(task); err != nil {
		t.Fatalf("Upsert() error = %v", err)
	}
	msg := feishu.Message{BotID: "bot-a", ChatID: "oc_chat", ChatType: "p2p", SenderID: testOwnerOpenID}
	for name, reply := range map[string]string{
		"list":   svc.handleScheduleCommand(context.Background(), "/schedule list", msg),
		"status": svc.handleScheduleCommand(context.Background(), "/schedule status "+task.ID, msg),
	} {
		if !strings.Contains(reply, "![](/path/to/img)") {
			t.Fatalf("%s reply = %q, want original image example retained", name, reply)
		}
	}
}

func TestHandleScheduleCommandAddCronSpec(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule add 0 9 * * 1 生成周报",
	}

	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule add cron) error = %v", err)
	}
	if !strings.Contains(reply, "触发：0 9 * * 1") {
		t.Fatalf("reply = %q, want cron spec", reply)
	}
	tasks := svc.scheduledTaskStoreForBotID("bot-a").List()
	if len(tasks) != 1 || tasks[0].Spec != "0 9 * * 1" || tasks[0].Prompt != "生成周报" {
		t.Fatalf("tasks = %+v, want cron task", tasks)
	}
}

func TestHandleScheduleCommandSanitizesSecretPromptBeforePersisting(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}}},
	}
	rt := &fakeRuntime{newSessionInfo: acp.SessionInfo{SessionID: "acp-schedule-secret"}, promptReply: "schedule done"}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	svc.setRuntime(rt)
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule_secret",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule add @every 1h 配置模型 BASE_URL=https://example.com API_KEY=sk-schedule-secret",
	}

	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule add secret) error = %v", err)
	}
	if !strings.Contains(reply, "已创建定时任务：task-") {
		t.Fatalf("reply = %q, want created task", reply)
	}
	store := svc.scheduledTaskStoreForBotID("bot-a")
	tasks := store.List()
	if len(tasks) != 1 {
		t.Fatalf("tasks = %+v, want one task", tasks)
	}
	task := tasks[0]
	if strings.Contains(task.Prompt, "sk-schedule-secret") || strings.Contains(task.Prompt, secretInputNoticeTemplate) {
		t.Fatalf("persisted prompt = %q, should not include raw secret or runtime notice", task.Prompt)
	}
	if !strings.Contains(task.Prompt, "BASE_URL=https://example.com") || !strings.Contains(task.Prompt, "API_KEY=[已隐藏: ") {
		t.Fatalf("persisted prompt = %q, want base URL and secret file placeholder", task.Prompt)
	}
	list := svc.handleScheduleCommand(context.Background(), "/schedule list", msg)
	status := svc.handleScheduleCommand(context.Background(), "/schedule status "+task.ID, msg)
	for name, text := range map[string]string{"list": list, "status": status} {
		if strings.Contains(text, "sk-schedule-secret") || strings.Contains(text, ".local/secret-inputs") {
			t.Fatalf("%s output = %q, should not expose raw secret or secret path", name, text)
		}
		if !strings.Contains(text, "API_KEY="+secretInputPlaceholder) {
			t.Fatalf("%s output = %q, want display placeholder", name, text)
		}
	}
	data, err := os.ReadFile(filepath.Join(workspace, ".local", secretInputsDirName, "om_schedule_secret", "secret-1.txt"))
	if err != nil {
		t.Fatalf("ReadFile(secret) error = %v", err)
	}
	if string(data) != "sk-schedule-secret" {
		t.Fatalf("secret file content = %q, want raw secret", string(data))
	}

	runResult, err := svc.runScheduledTaskOnce(context.Background(), task, "run-1", time.Now(), workspace, noopTriggerSink{})
	if err != nil {
		t.Fatalf("runScheduledTaskOnce() error = %v", err)
	}
	if runResult.TriggerResult.Request.Prompt == "" {
		t.Fatalf("trigger result = %+v, want request prompt", runResult.TriggerResult)
	}
	calls := rt.promptCallsSnapshot()
	if len(calls) != 1 {
		t.Fatalf("promptCalls = %+v, want one schedule runtime call", calls)
	}
	prompt := calls[0].Text
	if strings.Contains(prompt, "sk-schedule-secret") {
		t.Fatalf("runtime prompt = %q, should not include raw secret", prompt)
	}
	if !strings.Contains(prompt, secretInputNoticeTemplate) || !strings.Contains(prompt, "API_KEY=[已隐藏: ") {
		t.Fatalf("runtime prompt = %q, want notice and placeholder", prompt)
	}
}

func TestHandleScheduleEditCommandUpdatesEnabledTaskAndReregistersJob(t *testing.T) {
	workspace := t.TempDir()
	defaultCwd := t.TempDir()
	explicitCwd := t.TempDir()
	cfg := config.Config{
		Bots: []config.BotConfig{{
			ID:           "bot-a",
			Workspace:    workspace,
			OwnerOpenIDs: []string{testOwnerOpenID},
		}},
		AgentList: []config.NamedAgentConfig{
			{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: defaultCwd}},
			{Name: "claude", AgentConfig: config.AgentConfig{Command: "claude", DefaultCwd: t.TempDir()}},
		},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:            "bot-a",
		ChatID:           "oc_chat",
		ChatType:         "group",
		GroupMessageType: "thread",
		ThreadID:         "omt_thread",
		MessageID:        "om_schedule",
		SenderID:         testOwnerOpenID,
		Workspace:        workspace,
		Text:             "@智能助手 /schedule add @every 1h 生成日报",
		Mentions:         testBotMentions(),
	}
	if _, err := handleFeishuMessage(t, svc, context.Background(), msg); err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule add) error = %v", err)
	}
	store := svc.scheduledTaskStoreForBotID("bot-a")
	tasks := store.List()
	if len(tasks) != 1 {
		t.Fatalf("tasks = %+v, want one created task", tasks)
	}
	task := tasks[0]
	createdAt := task.CreatedAt
	updatedAt := task.UpdatedAt
	if got := svc.scheduledTaskJobCount(); got != 1 {
		t.Fatalf("scheduledTaskJobCount() = %d, want created task registered", got)
	}

	reply := svc.handleScheduleCommand(context.Background(), "/schedule edit "+task.ID+" --cwd "+explicitCwd+" --agent claude 0 9 * * 1 生成周报", msg)
	for _, want := range []string{
		"已更新定时任务：" + task.ID,
		"状态：启用",
		"触发：0 9 * * 1",
		"agent：claude",
		"cwd：" + explicitCwd,
		"prompt：生成周报",
		"回传：IM oc_chat",
	} {
		if !strings.Contains(reply, want) {
			t.Fatalf("reply = %q, want %q", reply, want)
		}
	}
	if strings.Contains(reply, "回传：IM oc_chat /") {
		t.Fatalf("reply = %q, want chat root result sink without thread", reply)
	}
	edited, ok := store.Get(task.ID)
	if !ok {
		t.Fatalf("Get(%s) ok = false", task.ID)
	}
	if !edited.Enabled || edited.Spec != "0 9 * * 1" || edited.AgentName != "claude" || edited.Cwd != explicitCwd || edited.Prompt != "生成周报" {
		t.Fatalf("edited task = %+v, want updated fields", edited)
	}
	if edited.CreatorOpenID != testOwnerOpenID || edited.CreatedFromChatID != "oc_chat" || edited.CreatedFromThreadID != "omt_thread" || edited.CreatedFromMessageID != "om_schedule" {
		t.Fatalf("edited task source = %+v, want preserved source", edited)
	}
	if edited.ResultSink != task.ResultSink {
		t.Fatalf("edited sink = %+v, want preserved %+v", edited.ResultSink, task.ResultSink)
	}
	if !edited.CreatedAt.Equal(createdAt) {
		t.Fatalf("CreatedAt = %s, want preserved %s", edited.CreatedAt, createdAt)
	}
	if !edited.UpdatedAt.After(updatedAt) && !edited.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("UpdatedAt = %s, want not before %s", edited.UpdatedAt, updatedAt)
	}
	if got := svc.scheduledTaskJobCount(); got != 1 {
		t.Fatalf("scheduledTaskJobCount() = %d, want edited enabled task registered", got)
	}
}

func TestHandleScheduleEditCommandKeepsDefaultsAndPausedState(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule add @every 1h 生成日报",
	}
	if _, err := handleFeishuMessage(t, svc, context.Background(), msg); err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule add) error = %v", err)
	}
	store := svc.scheduledTaskStoreForBotID("bot-a")
	task := store.List()[0]
	if pause := svc.handleScheduleCommand(context.Background(), "/schedule pause "+task.ID, msg); pause != "已暂停定时任务："+task.ID {
		t.Fatalf("pause reply = %q", pause)
	}
	if got := svc.scheduledTaskJobCount(); got != 0 {
		t.Fatalf("scheduledTaskJobCount() = %d, want paused task stopped", got)
	}

	reply := svc.handleScheduleCommand(context.Background(), "/schedule edit "+task.ID+" @every 2h 生成双小时日报", msg)
	for _, want := range []string{
		"已更新定时任务：" + task.ID,
		"状态：暂停",
		"触发：@every 2h",
		"agent：traex",
		"cwd：" + cwd,
		"prompt：生成双小时日报",
	} {
		if !strings.Contains(reply, want) {
			t.Fatalf("reply = %q, want %q", reply, want)
		}
	}
	edited, ok := store.Get(task.ID)
	if !ok {
		t.Fatalf("Get(%s) ok = false", task.ID)
	}
	if edited.Enabled || edited.Spec != "@every 2h" || edited.AgentName != "traex" || edited.Cwd != cwd || edited.Prompt != "生成双小时日报" {
		t.Fatalf("edited task = %+v, want updated prompt/spec and preserved defaults", edited)
	}
	if got := svc.scheduledTaskJobCount(); got != 0 {
		t.Fatalf("scheduledTaskJobCount() = %d, want edited paused task not registered", got)
	}
}

func TestHandleScheduleEditCommandRejectsMissingTaskAndInvalidArgs(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
	}

	reply := svc.handleScheduleCommand(context.Background(), "/schedule edit missing @every 1h 生成日报", msg)
	if reply != "定时任务不存在：missing" {
		t.Fatalf("reply = %q, want missing task rejection", reply)
	}

	if _, err := handleFeishuMessage(t, svc, context.Background(), feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule add @every 1h 生成日报",
	}); err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule add) error = %v", err)
	}
	task := svc.scheduledTaskStoreForBotID("bot-a").List()[0]

	reply = svc.handleScheduleCommand(context.Background(), "/schedule edit "+task.ID+" --agent missing @every 1h 生成日报", msg)
	if reply != "未知 agent：missing" {
		t.Fatalf("reply = %q, want unknown agent rejection", reply)
	}

	reply = svc.handleScheduleCommand(context.Background(), "/schedule edit "+task.ID+" bad spec", msg)
	if !strings.Contains(reply, "cron spec 需要 5 段") {
		t.Fatalf("reply = %q, want invalid spec rejection", reply)
	}
}

func TestHandleScheduleRunCommandStartsImmediateRunAndSendsResult(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots: []config.BotConfig{{
			ID:           "bot-a",
			Workspace:    workspace,
			OwnerOpenIDs: []string{testOwnerOpenID},
		}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	rt := &fakeRuntime{
		newSessionInfo: acp.SessionInfo{SessionID: "acp-run-now"},
		promptReply:    "立即执行完成",
	}
	svc.setRuntime(rt)
	type sentResult struct {
		msg  feishu.Message
		text string
	}
	sent := make(chan sentResult, 1)
	svc.setScheduledTaskIMSender("bot-a", func(ctx context.Context, msg feishu.Message, text string, render feishu.OutboundRenderContext) error {
		sent <- sentResult{msg: msg, text: text}
		return nil
	})
	msg := feishu.Message{
		BotID:            "bot-a",
		ChatID:           "oc_chat",
		ChatType:         "group",
		GroupMessageType: "thread",
		ThreadID:         "omt_thread",
		MessageID:        "om_schedule",
		SenderID:         testOwnerOpenID,
		Workspace:        workspace,
		Text:             "@智能助手 /schedule add @every 1h 生成日报",
		Mentions:         testBotMentions(),
	}
	addReply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule add) error = %v", err)
	}
	if !strings.Contains(addReply, "已创建定时任务：task-") {
		t.Fatalf("add reply = %q, want created task", addReply)
	}
	tasks := svc.scheduledTaskStoreForBotID("bot-a").List()
	if len(tasks) != 1 {
		t.Fatalf("tasks = %+v, want one task", tasks)
	}

	runReply := svc.handleScheduleCommand(context.Background(), "/schedule run "+tasks[0].ID, msg)
	if !strings.Contains(runReply, "已开始立即执行定时任务："+tasks[0].ID) || !strings.Contains(runReply, "run："+tasks[0].ID+"-") {
		t.Fatalf("run reply = %q, want immediate run ack", runReply)
	}
	if strings.Contains(runReply, missedSchedulePolicyText()) {
		t.Fatalf("run reply = %q, manual run should not be presented as missed-run policy handling", runReply)
	}
	waitForCondition(t, time.Second, func() bool { return rt.promptCallCount() == 1 })

	var gotSent sentResult
	select {
	case gotSent = <-sent:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for immediate run result sink")
	}
	if gotSent.text != "立即执行完成" {
		t.Fatalf("sent text = %q, want immediate run result", gotSent.text)
	}
	if gotSent.msg.BotID != "bot-a" || gotSent.msg.ChatID != "oc_chat" || gotSent.msg.ThreadID != "" || gotSent.msg.MessageID != "" || gotSent.msg.ForceReplyInThread {
		t.Fatalf("sent message = %+v, want new root result message target", gotSent.msg)
	}
	rt.mu.Lock()
	promptCalls := append([]fakePromptCall(nil), rt.promptCalls...)
	newCalls := append([]fakeNewCall(nil), rt.newCalls...)
	rt.mu.Unlock()
	if len(promptCalls) != 1 || !strings.Contains(promptCalls[0].Text, "生成日报") || !strings.Contains(promptCalls[0].Text, `"source": "schedule"`) {
		t.Fatalf("promptCalls = %+v, want schedule prompt", promptCalls)
	}
	if len(newCalls) != 1 || newCalls[0].Key.Source != sessionSourceSchedule || newCalls[0].Key.MainID != "task:"+tasks[0].ID || newCalls[0].Workspace != workspace {
		t.Fatalf("newCalls = %+v, want immediate schedule session in bot workspace", newCalls)
	}
	last, ok := svc.lastScheduleRunStatus(tasks[0])
	if !ok || last.State != scheduleRunCompleted {
		t.Fatalf("last status = %+v ok=%v, want completed immediate run", last, ok)
	}
}

func TestHandleScheduleRunCommandRejectsMissingTask(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: t.TempDir()}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
	}

	reply := svc.handleScheduleCommand(context.Background(), "/schedule run missing", msg)
	if reply != "定时任务不存在：missing" {
		t.Fatalf("reply = %q, want missing task rejection", reply)
	}
}

func TestHandleScheduleCommandAddSupportsExplicitCwdAndAgent(t *testing.T) {
	workspace := t.TempDir()
	defaultCwd := t.TempDir()
	explicitCwd := t.TempDir()
	cfg := config.Config{
		Bots: []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{
			{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: defaultCwd}},
			{Name: "claude", AgentConfig: config.AgentConfig{Command: "claude", DefaultCwd: t.TempDir()}},
		},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule add --cwd " + explicitCwd + " --agent claude @every 30m 生成指定项目日报",
	}

	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule add explicit flags) error = %v", err)
	}
	if !strings.Contains(reply, "agent：claude") || !strings.Contains(reply, "cwd："+explicitCwd) {
		t.Fatalf("reply = %q, want explicit agent and cwd", reply)
	}
	tasks := svc.scheduledTaskStoreForBotID("bot-a").List()
	if len(tasks) != 1 || tasks[0].AgentName != "claude" || tasks[0].Cwd != explicitCwd || tasks[0].Prompt != "生成指定项目日报" {
		t.Fatalf("tasks = %+v, want explicit agent/cwd persisted", tasks)
	}
}

func TestHandleScheduleOnceCommandSupportsExplicitFlags(t *testing.T) {
	workspace := t.TempDir()
	defaultCwd := t.TempDir()
	explicitCwd := t.TempDir()
	cfg := config.Config{
		Bots: []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{
			{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: defaultCwd}},
			{Name: "claude", AgentConfig: config.AgentConfig{Command: "claude", DefaultCwd: t.TempDir()}},
		},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))

	at := time.Now().UTC().Add(48 * time.Hour).Format("2006-01-02 15:04")
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_once",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule once --cwd=" + explicitCwd + " --agent=claude --tz=UTC " + at + " 生成指定项目一次性早报",
	}

	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule once explicit flags) error = %v", err)
	}
	for _, want := range []string{"已创建一次性任务：task-", "触发：@at " + at, "agent：claude", "cwd：" + explicitCwd} {
		if !strings.Contains(reply, want) {
			t.Fatalf("reply = %q, want %q", reply, want)
		}
	}
	tasks := svc.scheduledTaskStoreForBotID("bot-a").List()
	if len(tasks) != 1 || !tasks[0].Once || tasks[0].Spec != "@at "+at || tasks[0].Timezone != "UTC" || tasks[0].AgentName != "claude" || tasks[0].Cwd != explicitCwd || tasks[0].Prompt != "生成指定项目一次性早报" {
		t.Fatalf("tasks = %+v, want explicit once flags persisted", tasks)
	}
}

func TestHandleScheduleHowCommandReturnsRecommendedAddCommand(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}}},
	}
	rt := &fakeRuntime{newSessionID: "acp-session-1", promptReply: "/schedule add 0 8 * * * 执行 scripts/report.sh"}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	svc.setRuntime(rt)
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule how 每天上午 8 点执行 scripts/report.sh",
	}

	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule how) error = %v", err)
	}
	if reply != "/schedule add 0 8 * * * 执行 scripts/report.sh" {
		t.Fatalf("reply = %q, want recommended /schedule add command", reply)
	}
	if rt.promptCallCount() != 1 {
		t.Fatalf("prompt calls = %d, want /schedule how to ask model once", rt.promptCallCount())
	}
	rt.mu.Lock()
	prompt := rt.promptCalls[0].Text
	rt.mu.Unlock()
	for _, want := range []string{
		"每天上午 8 点执行 scripts/report.sh",
		"## /schedule add 命令格式（循环）",
		"每天上午 8 点应生成 0 8 * * *",
		missedSchedulePolicyText(),
		"最终只返回一条 /schedule 命令",
		"不要真正创建任务，只生成命令",
	} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("prompt = %q, want %q", prompt, want)
		}
	}
	if tasks := svc.scheduledTaskStoreForBotID("bot-a").List(); len(tasks) != 0 {
		t.Fatalf("tasks = %+v, want /schedule how not to create task", tasks)
	}
}

func TestHandleScheduleCommandAddRejectsInvalidExplicitFlags(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
	}

	msg.Text = "/schedule add --agent missing @every 1h 生成日报"
	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(invalid agent) error = %v", err)
	}
	if reply != "未知 agent：missing" {
		t.Fatalf("reply = %q, want unknown agent rejection", reply)
	}

	msg.Text = "/schedule add --cwd " + filepath.Join(t.TempDir(), "missing") + " @every 1h 生成日报"
	reply, err = handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(invalid cwd) error = %v", err)
	}
	if !strings.Contains(reply, "工作目录不可访问") {
		t.Fatalf("reply = %q, want cwd validation error", reply)
	}
}

func TestHandleScheduleCommandRejectsNonOwner(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: t.TempDir()}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))

	reply, err := svc.HandleFeishuMessage(context.Background(), feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_schedule",
		SenderID:  "ou_other",
		Workspace: workspace,
		Text:      "/schedule list",
	})
	if err != nil {
		t.Fatalf("HandleFeishuMessage(non-owner /schedule) error = %v", err)
	}
	if reply != "只有 bot owner 可以执行斜杠命令。" {
		t.Fatalf("reply = %q, want owner-only rejection", reply)
	}
}

func TestOnceScheduleSpecFiresOnceThenExpires(t *testing.T) {
	at := time.Now().Add(time.Hour)
	spec := onceScheduleSpec{at: at}
	next, ok := spec.Next(time.Now())
	if !ok || !next.Equal(at) {
		t.Fatalf("Next(before) = %s %v, want %s true", next, ok, at)
	}
	if _, ok := spec.Next(at.Add(time.Second)); ok {
		t.Fatal("Next(after at) = ok true, want false")
	}
}

func TestParseOnceAtSpecUsesLocalAndRFC3339(t *testing.T) {
	now := time.Now()

	// RFC3339 保留绝对时刻与时区偏移。
	rfcAt := now.In(time.FixedZone("UTC+8", 8*60*60)).Add(48 * time.Hour).Truncate(time.Second)
	rfcValue := rfcAt.Format(time.RFC3339)
	rfc, err := parseOnceAtSpec(rfcValue, "")
	if err != nil {
		t.Fatalf("parseOnceAtSpec(RFC3339) error = %v", err)
	}
	next, ok := rfc.Next(now)
	if !ok {
		t.Fatal("RFC3339 Next = false, want true")
	}
	want, _ := time.Parse(time.RFC3339, rfcValue)
	if !next.Equal(want) {
		t.Fatalf("RFC3339 next = %s, want %s", next, want)
	}

	// "YYYY-MM-DD HH:MM" 按给定（或 local）时区解释。
	localAt := now.In(time.Local).Add(48 * time.Hour).Truncate(time.Minute)
	localValue := localAt.Format("2006-01-02 15:04")
	local, err := parseOnceAtSpec(localValue, "")
	if err != nil {
		t.Fatalf("parseOnceAtSpec(local) error = %v", err)
	}
	nextLocal, ok := local.Next(now)
	if !ok {
		t.Fatal("local Next = false, want true")
	}
	wantLocal, _ := time.ParseInLocation("2006-01-02 15:04", localValue, time.Local)
	if !nextLocal.Equal(wantLocal) {
		t.Fatalf("local next = %s, want %s", nextLocal, wantLocal)
	}

	if _, err := parseOnceAtSpec("not-a-time", ""); err == nil {
		t.Fatal("parseOnceAtSpec(invalid) error = nil, want error")
	}
}

func TestHandleScheduleOnceCommandFiresAndDeletes(t *testing.T) {
	workspace := t.TempDir()
	cwd := t.TempDir()
	cfg := config.Config{
		Bots: []config.BotConfig{{
			ID:           "bot-a",
			Workspace:    workspace,
			OwnerOpenIDs: []string{testOwnerOpenID},
		}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: cwd}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	rt := &fakeRuntime{
		newSessionInfo: acp.SessionInfo{SessionID: "acp-once"},
		promptReply:    "一次性任务完成",
	}
	svc.setRuntime(rt)
	sent := make(chan string, 1)
	svc.setScheduledTaskIMSender("bot-a", func(ctx context.Context, msg feishu.Message, text string, render feishu.OutboundRenderContext) error {
		sent <- text
		return nil
	})

	at := time.Now().Add(2 * time.Second).Format(time.RFC3339)
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_once",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule once " + at + " 生成一次性早报",
	}
	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage(/schedule once) error = %v", err)
	}
	if !strings.Contains(reply, "已创建一次性任务：task-") || !strings.Contains(reply, "触发：@at "+at) {
		t.Fatalf("once reply = %q, want one-shot summary with trigger time", reply)
	}
	store := svc.scheduledTaskStoreForBotID("bot-a")
	tasks := store.List()
	if len(tasks) != 1 || !tasks[0].Once || tasks[0].Spec != "@at "+at || tasks[0].Prompt != "生成一次性早报" {
		t.Fatalf("tasks = %+v, want persisted once task", tasks)
	}
	if got := svc.scheduledTaskJobCount(); got != 1 {
		t.Fatalf("job count = %d, want once task registered", got)
	}
	taskID := tasks[0].ID

	// 等到任务执行、结果回传，并确认任务已从存储和内存中删除。
	waitForCondition(t, 3*time.Second, func() bool {
		return rt.promptCallCount() == 1 && len(store.List()) == 0 && svc.scheduledTaskJobCount() == 0
	})
	select {
	case text := <-sent:
		if text != "一次性任务完成" {
			t.Fatalf("sent text = %q, want prompt reply", text)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for once run result sink")
	}
	if _, ok := store.Get(taskID); ok {
		t.Fatal("once task still present after firing")
	}
}

func TestHandleScheduleOnceCommandRejectsPastTime(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace, OwnerOpenIDs: []string{testOwnerOpenID}}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex", DefaultCwd: t.TempDir()}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	msg := feishu.Message{
		BotID:     "bot-a",
		ChatID:    "oc_chat",
		ChatType:  "p2p",
		MessageID: "om_once",
		SenderID:  testOwnerOpenID,
		Workspace: workspace,
		Text:      "/schedule once 2020-01-01 09:00 过期任务",
	}
	reply, err := handleFeishuMessage(t, svc, context.Background(), msg)
	if err != nil {
		t.Fatalf("HandleFeishuMessage error = %v", err)
	}
	if !strings.Contains(reply, "执行时间必须在将来") {
		t.Fatalf("reply = %q, want future-time rejection", reply)
	}
	if tasks := svc.scheduledTaskStoreForBotID("bot-a").List(); len(tasks) != 0 {
		t.Fatalf("tasks = %+v, want none persisted", tasks)
	}
}

func TestImmediateScheduleRunClaimsLimitAndDisablesTask(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex"}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	svc.setRuntime(&fakeRuntime{newSessionInfo: acp.SessionInfo{SessionID: "acp-manual"}, promptReply: "done"})
	store := svc.scheduledTaskStoreForBotID("bot-a")
	task, err := store.Upsert(ScheduledTask{
		ID: "manual-limited", BotID: "bot-a", Enabled: true, Spec: "@every 1h", AgentName: "traex", Cwd: workspace,
		Prompt: "run", MaxRuns: 1, OverlapPolicy: scheduleOverlapSkipIfRunning,
	})
	if err != nil {
		t.Fatal(err)
	}
	runID, err := svc.startImmediateScheduleRun(context.Background(), task, workspace)
	if err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		stored, ok := store.Get(task.ID)
		status, statusOK := svc.scheduleRunStatus(task, runID)
		return ok && !stored.Enabled && stored.RunCount == 1 && statusOK && status.State == scheduleRunCompleted
	})
	latest, _ := store.Get(task.ID)
	if _, err := svc.startImmediateScheduleRun(context.Background(), latest, workspace); err == nil || !strings.Contains(err.Error(), "最大执行次数") {
		t.Fatalf("second manual run error = %v, want max-runs rejection", err)
	}
}

func TestImmediateScheduleRunRetriesDisablePersistence(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex"}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	blockPrompt := make(chan struct{})
	rt := &fakeRuntime{newSessionInfo: acp.SessionInfo{SessionID: "acp-manual"}, promptReply: "done", blockPrompt: blockPrompt}
	svc.setRuntime(rt)
	svc.scheduler.persistenceRetryBase = time.Millisecond
	store := svc.scheduledTaskStoreForBotID("bot-a")
	task, err := store.Upsert(ScheduledTask{
		ID: "manual-persist", BotID: "bot-a", Enabled: true, Spec: "@every 1h", AgentName: "traex", Cwd: workspace,
		Prompt: "run", MaxRuns: 1, OverlapPolicy: scheduleOverlapSkipIfRunning,
	})
	if err != nil {
		t.Fatal(err)
	}
	runID, err := svc.startImmediateScheduleRun(context.Background(), task, workspace)
	if err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool { return rt.promptCallCount() == 1 })

	storePath := workspaceLocalPath(workspace, "scheduled_tasks.json")
	blockingPath := filepath.Join(workspace, "blocking")
	if err := os.WriteFile(blockingPath, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	setScheduledTaskStorePathForTest(store, filepath.Join(blockingPath, "scheduled_tasks.json"))
	close(blockPrompt)
	waitForCondition(t, time.Second, func() bool {
		stored, ok := store.Get(task.ID)
		status, statusOK := svc.scheduleRunStatus(task, runID)
		return ok && stored.Enabled && statusOK && status.State == scheduleRunCompleted && svc.scheduledTaskJobCount() == 1
	})

	setScheduledTaskStorePathForTest(store, storePath)
	waitForCondition(t, time.Second, func() bool {
		stored, ok := store.Get(task.ID)
		return ok && !stored.Enabled && svc.scheduledTaskJobCount() == 0
	})
}

func TestImmediateScheduleRunIsTrackedAndCancelable(t *testing.T) {
	workspace := t.TempDir()
	cfg := config.Config{
		Bots:      []config.BotConfig{{ID: "bot-a", Workspace: workspace}},
		AgentList: []config.NamedAgentConfig{{Name: "traex", AgentConfig: config.AgentConfig{Command: "traex"}}},
	}
	svc := NewService(cfg, NewSessionStore(filepath.Join(workspace, "sessions.json")))
	rt := &fakeRuntime{newSessionInfo: acp.SessionInfo{SessionID: "acp-manual"}, blockPrompt: make(chan struct{})}
	svc.setRuntime(rt)
	store := svc.scheduledTaskStoreForBotID("bot-a")
	task, err := store.Upsert(ScheduledTask{
		ID: "manual-cancel", BotID: "bot-a", Enabled: false, Spec: "@every 1h", AgentName: "traex", Cwd: workspace,
		Prompt: "run", MaxRuns: 2, RunTimeoutSec: 60, OverlapPolicy: scheduleOverlapSkipIfRunning,
	})
	if err != nil {
		t.Fatal(err)
	}
	runID, err := svc.startImmediateScheduleRun(context.Background(), task, workspace)
	if err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool { return rt.promptCallCount() == 1 && svc.scheduledTaskJobCount() == 1 })
	svc.stopScheduledTask(context.Background(), task)
	waitForCondition(t, time.Second, func() bool {
		status, ok := svc.scheduleRunStatus(task, runID)
		return ok && status.State == scheduleRunCancelled
	})
	if got := svc.scheduledTaskJobCount(); got != 0 {
		t.Fatalf("job count = %d, want manual run removed after stop", got)
	}
}

func TestScheduledTaskRunContextAppliesTimeout(t *testing.T) {
	ctx, cancel := scheduledTaskRunContext(context.Background(), ScheduledTask{RunTimeoutSec: 1})
	defer cancel()
	select {
	case <-ctx.Done():
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatalf("context error = %v, want deadline exceeded", ctx.Err())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("run timeout was not applied")
	}
}
