package bridge

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/youthlin/lark-acp-bridge/internal/acp"
	"github.com/youthlin/lark-acp-bridge/internal/config"
	"github.com/youthlin/lark-acp-bridge/internal/feishu"
)

func (s *Service) wikiConfigForBot(botID string) config.WikiConfig {
	bot, ok := s.botConfig(botID)
	if !ok {
		return config.WikiConfig{}
	}
	return bot.Wiki
}

func wikiAgentNameForSource(cfg config.WikiConfig, sourceAgent string) string {
	if agent := strings.TrimSpace(cfg.Agent); agent != "" {
		return agent
	}
	return strings.TrimSpace(sourceAgent)
}

func (s *Service) handleWikiAgentCommand(ctx context.Context, fields []string, msg feishu.Message) string {
	if !s.slashCommandAllowed(msg) {
		return "只有 bot owner 可以设置统一 wiki agent。"
	}
	bot, ok := s.botConfig(msg.BotID)
	if !ok {
		return "未找到当前 bot 配置。"
	}
	if len(fields) < 3 {
		effective := wikiAgentNameForSource(bot.Wiki, "")
		if effective == "" {
			effective = "跟随各来源会话"
		}
		model := strings.TrimSpace(bot.Wiki.Model)
		if model == "" {
			model = "未单独设置（使用 companion 当前模型）"
		}
		return fmt.Sprintf("统一 wiki agent：%s\nwiki model：%s\n可用 agent：%s\n设置：/wiki agent <name>；恢复跟随来源：/wiki agent auto",
			effective, model, strings.Join(s.registry.Names(), ", "))
	}

	target := strings.TrimSpace(fields[2])
	reset := target == "auto" || target == "source" || target == "follow"
	agentName := ""
	if !reset {
		if _, ok := s.registry.Get(target); !ok {
			return fmt.Sprintf("未找到 agent %q；可用 agent：%s", target, strings.Join(s.registry.Names(), ", "))
		}
		agentName = target
	}
	previousAgent := strings.TrimSpace(bot.Wiki.Agent)
	if message := s.updateWikiConfig(msg.BotID, "", func(cfg *config.WikiConfig) {
		if reset {
			cfg.Agent = ""
			cfg.Model = ""
			return
		}
		cfg.Agent = agentName
		if previousAgent != agentName {
			// 不同 agent 的模型 value 不兼容，切换 agent 后应重新选择。
			cfg.Model = ""
		}
	}); message != "" {
		return message
	}
	return wikiAgentUpdateResult(agentName, reset)
}

func wikiAgentUpdateResult(agentName string, reset bool) string {
	if reset {
		return "已恢复为跟随来源会话的 agent，并清除统一 wiki model。"
	}
	return "已设置统一 wiki agent：" + agentName + "。\n下一次知识沉淀开始时使用新 agent；如需指定模型，请执行 /wiki model <name|value>。"
}

func (s *Service) handleWikiModelCommand(ctx context.Context, text string, fields []string, msg feishu.Message) string {
	if !s.slashCommandAllowed(msg) {
		return "只有 bot owner 可以设置 wiki model。"
	}
	cfg := s.wikiConfigForBot(msg.BotID)
	agentName := strings.TrimSpace(cfg.Agent)
	if agentName == "" {
		return "请先执行 /wiki agent <name> 设置统一 agent；未统一 agent 时不能安全地共享模型 value。"
	}
	agent, ok := s.registry.Get(agentName)
	if !ok {
		return "统一 wiki agent 不存在：" + agentName
	}
	coordinator := s.wikiCoordinator(msg.BotID)
	if coordinator == nil {
		return "当前 bot 未启用本地 trace，wiki companion 不可用。"
	}
	if len(fields) >= 3 {
		target := strings.TrimSpace(commandRemainder(text, 2))
		if target == "auto" || target == "default" || target == "reset" {
			if err := s.updateWikiConfigValue(msg.BotID, agentName, func(cfg *config.WikiConfig) {
				cfg.Model = ""
			}); err != nil {
				return "清除 wiki model 配置失败：" + err.Error()
			}
			return "已清除统一 wiki model 覆盖；后续沿用 companion 当前模型或 ACP 默认模型。"
		}
	}
	companion, runtime, err := coordinator.companionSession(ctx, agent, agentName)
	if err != nil {
		return "获取 wiki companion 失败：" + err.Error()
	}

	if len(fields) < 3 {
		lines := []string{
			"wiki agent：" + agentName,
			"配置的 model value：" + firstNonEmpty(cfg.Model, "未设置"),
			"companion 当前模型：" + firstNonEmpty(currentModelDisplayName(companion), "未知"),
		}
		if opt, ok := findModelConfigOption(companion); ok && len(opt.Options) > 0 {
			lines = append(lines, "", "可用模型（可直接用 name 设置）：")
			for _, value := range flattenConfigOptionValues(opt.Options) {
				if strings.TrimSpace(value.Value) == "" {
					continue
				}
				name := strings.TrimSpace(value.Name)
				if name == "" || name == value.Value {
					name = value.Value
				} else {
					name += "（" + value.Value + "）"
				}
				lines = append(lines, "- "+name)
			}
		}
		lines = append(lines, "", "设置：/wiki model <name|value>")
		return strings.Join(lines, "\n")
	}

	target := strings.TrimSpace(commandRemainder(text, 2))
	_, value, display, err := coordinator.applyWikiModel(ctx, companion, agent, runtime, target)
	if err != nil {
		return "设置 wiki model 失败：" + err.Error()
	}
	if err := s.updateWikiConfigValue(msg.BotID, agentName, func(cfg *config.WikiConfig) {
		cfg.Model = value
	}); err != nil {
		return "模型已在当前 wiki companion 生效，但写入 bot 配置失败：" + err.Error()
	}
	return fmt.Sprintf("已设置 wiki model：%s\n稳定 value：%s\n下一次知识沉淀继续使用该模型。", display, value)
}

// updateWikiConfig 串行化配置文件写入与进程内快照更新。
func (s *Service) updateWikiConfig(botID, expectedAgent string, update func(*config.WikiConfig)) string {
	if strings.TrimSpace(s.configPath) == "" {
		return "当前 bridge 没有配置文件路径，不能修改 wiki 配置。"
	}
	s.configMu.Lock()
	defer s.configMu.Unlock()
	index := botConfigIndex(s.cfg.Bots, botID)
	if index < 0 {
		return "未找到当前 bot 配置。"
	}
	if expectedAgent != "" && s.cfg.Bots[index].Wiki.Agent != expectedAgent {
		return "wiki agent 已被其他操作修改，请重新执行 /wiki model。"
	}
	updated, err := config.UpdateBotWiki(s.configPath, s.cfg.Bots[index].ID, func(cfg *config.WikiConfig) {
		if expectedAgent != "" {
			cfg.Agent = expectedAgent
		}
		if update != nil {
			update(cfg)
		}
	})
	if err != nil {
		return "写入 wiki 配置失败：" + err.Error()
	}
	s.cfg.Bots[index].Wiki = updated
	return ""
}

func (s *Service) updateWikiConfigValue(botID, expectedAgent string, update func(*config.WikiConfig)) error {
	if message := s.updateWikiConfig(botID, expectedAgent, update); message != "" {
		return fmt.Errorf("%s", message)
	}
	return nil
}

func (c *wikiCoordinator) applyConfiguredWikiModel(ctx context.Context, companion Session, agent config.AgentConfig, runtime runtimeKey) (Session, error) {
	target := c.service.wikiConfigForBot(c.botID).Model
	if strings.TrimSpace(target) == "" {
		return companion, nil
	}
	updated, _, _, err := c.applyWikiModel(ctx, companion, agent, runtime, target)
	return updated, err
}

func (c *wikiCoordinator) applyWikiModel(ctx context.Context, companion Session, agent config.AgentConfig, runtime runtimeKey, target string) (Session, string, string, error) {
	target = strings.TrimSpace(target)
	if target == "" {
		return companion, "", "", fmt.Errorf("model 不能为空")
	}
	modelOpt, ok := findModelConfigOption(companion)
	if !ok {
		return companion, "", "", fmt.Errorf("ACP agent 尚未上报 model 配置项")
	}
	value, ok := resolveModelValue(modelOpt, target)
	if !ok {
		return companion, "", "", fmt.Errorf("不支持的模型 %q；请先执行 /wiki model 查看可选值", target)
	}
	display := configOptionDisplayName(modelOpt, value)
	if currentModelDisplay(companion) == value {
		return companion, value, display, nil
	}
	options, err := c.service.runtime.SetConfigOptionWithRuntimeKey(ctx, runtime, companion, agent, modelOpt.ID, value)
	if err != nil {
		return companion, "", "", err
	}
	companion.ConfigOptions = append([]acp.SessionConfigOption(nil), options...)
	if current := currentModelDisplay(companion); current != "" && current != value {
		return companion, "", "", fmt.Errorf("ACP 未确认模型切换，当前值仍为 %s", current)
	}
	if err := c.saveCompanionOptions(companion.AgentName, options, value); err != nil {
		return companion, "", "", err
	}
	return companion, value, display, nil
}

func (c *wikiCoordinator) saveCompanionOptions(agentName string, options []acp.SessionConfigOption, modelValue string) error {
	if c == nil || c.state == nil {
		return nil
	}
	return c.state.update(func(state *wikiState) {
		companion := state.Companions[agentName]
		companion.AgentName = agentName
		companion.ConfigOptions = append([]acp.SessionConfigOption(nil), options...)
		if companion.Models != nil && modelValue != "" {
			models := *companion.Models
			models.CurrentModelID = modelValue
			companion.Models = &models
		}
		companion.UpdatedAt = time.Now()
		state.Companions[agentName] = companion
	})
}
