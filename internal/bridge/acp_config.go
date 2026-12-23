package bridge

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/youthlin/lark-acp-bridge/internal/acp"
	"github.com/youthlin/lark-acp-bridge/internal/feishu"
)

func formatModelStatus(session Session) string {
	lines := []string{"当前会话模型："}
	current := currentModelDisplay(session)
	if current == "" {
		current = "未知"
	}
	lines = append(lines, current)
	modelOpt, hasModelOpt := findModelConfigOption(session)
	if hasModelOpt && len(modelOpt.Options) > 0 {
		lines = append(lines, "", "可用模型：")
		modelLoads := modelLoadPercentByID(session.Models)
		appendModelConfigOptionStatusLines(&lines, modelOpt.Options, modelValueString(modelOpt.CurrentValue), modelLoads)
	} else if session.Models != nil && len(session.Models.AvailableModels) > 0 {
		lines = append(lines, "", "可用模型：")
		for _, model := range session.Models.AvailableModels {
			if strings.TrimSpace(model.ModelID) == "" {
				continue
			}
			marker := ""
			if model.ModelID == session.Models.CurrentModelID {
				marker = " *"
			}
			label := model.ModelID
			if strings.TrimSpace(model.Name) != "" && model.Name != model.ModelID {
				label += " - " + strings.TrimSpace(model.Name)
			}
			if load := formatModelLoad(model.Meta); load != "" {
				label += " - " + load
			}
			lines = append(lines, marker+" "+label)
		}
	} else {
		lines = append(lines, "", "当前 ACP server 还没有上报可用模型。")
	}
	lines = append(lines, "", "设置模型：/model <model>")
	return strings.Join(lines, "\n")
}

func appendModelConfigOptionStatusLines(lines *[]string, values []acp.SessionConfigOptionValue, current string, modelLoads map[string]*int) {
	for _, opt := range values {
		if len(opt.Options) > 0 {
			appendModelConfigOptionStatusLines(lines, opt.Options, current, modelLoads)
			continue
		}
		value := strings.TrimSpace(opt.Value)
		if value == "" {
			continue
		}
		marker := ""
		if value == current {
			marker = " *"
		}
		label := value
		if strings.TrimSpace(opt.Name) != "" && opt.Name != opt.Value {
			label += " - " + strings.TrimSpace(opt.Name)
		}
		if load := formatModelOptionLoad(opt, modelLoads); load != "" {
			label += " - " + load
		}
		*lines = append(*lines, marker+" "+label)
	}
}

func formatModeStatus(session Session) string {
	lines := []string{"当前会话模式："}
	current := currentModeDisplay(session)
	if current == "" {
		current = "未知"
	}
	lines = append(lines, current)
	modeOpt, hasModeOpt := findModeConfigOption(session)
	if hasModeOpt && len(modeOpt.Options) > 0 {
		lines = append(lines, "", "可用模式：")
		for _, opt := range flattenConfigOptionValues(modeOpt.Options) {
			if strings.TrimSpace(opt.Value) == "" {
				continue
			}
			marker := ""
			if opt.Value == configOptionValueString(modeOpt.CurrentValue) {
				marker = " *"
			}
			label := opt.Value
			if strings.TrimSpace(opt.Name) != "" && opt.Name != opt.Value {
				label += " - " + strings.TrimSpace(opt.Name)
			}
			lines = append(lines, marker+" "+label)
		}
	} else if session.Mode != nil && len(session.Mode.AvailableModes) > 0 {
		lines = append(lines, "", "可用模式：")
		for _, mode := range session.Mode.AvailableModes {
			if strings.TrimSpace(mode.ModeID) == "" {
				continue
			}
			marker := ""
			if mode.ModeID == session.Mode.CurrentModeID {
				marker = " *"
			}
			label := mode.ModeID
			if strings.TrimSpace(mode.Name) != "" && mode.Name != mode.ModeID {
				label += " - " + strings.TrimSpace(mode.Name)
			}
			lines = append(lines, marker+" "+label)
		}
	} else {
		lines = append(lines, "", "当前 ACP server 还没有上报可用模式。")
	}
	lines = append(lines, "", "设置模式：/mode <mode>")
	return strings.Join(lines, "\n")
}

func formatConfigStatus(session Session) string {
	lines := []string{"当前 ACP 配置项："}
	if len(session.ConfigOptions) == 0 {
		lines = append(lines, "当前 ACP server 还没有上报可配置项。")
		return strings.Join(lines, "\n")
	}
	for _, opt := range session.ConfigOptions {
		if strings.TrimSpace(opt.ID) == "" {
			continue
		}
		lines = append(lines, " "+formatConfigOptionSummaryWithModelState(opt, session.Models))
	}
	if len(lines) == 1 {
		lines = append(lines, "当前 ACP server 还没有上报可配置项。")
		return strings.Join(lines, "\n")
	}
	lines = append(lines, "", "查看配置项：/config <id>", "设置配置项：/config <id> <value>")
	return strings.Join(lines, "\n")
}

func formatConfigOptionSummaryWithModelState(opt acp.SessionConfigOption, models *acp.SessionModelState) string {
	label := strings.TrimSpace(opt.ID)
	name := strings.TrimSpace(opt.Name)
	if name != "" && name != label {
		label += " - " + name
	}
	current := configOptionValueString(opt.CurrentValue)
	if current == "" {
		current = "未知"
	}
	optionType := strings.TrimSpace(opt.Type)
	if optionType == "" {
		optionType = "unknown"
	}
	if load := formatCurrentConfigOptionLoad(opt, models); load != "" {
		current += " (" + load + ")"
	}
	return fmt.Sprintf("%s [%s] = %s", label, optionType, current)
}

func flattenConfigOptionValues(values []acp.SessionConfigOptionValue) []acp.SessionConfigOptionValue {
	flattened := make([]acp.SessionConfigOptionValue, 0, len(values))
	for _, value := range values {
		if len(value.Options) > 0 {
			flattened = append(flattened, flattenConfigOptionValues(value.Options)...)
			continue
		}
		flattened = append(flattened, value)
	}
	return flattened
}

func formatConfigOptionDetailWithModelState(opt acp.SessionConfigOption, models *acp.SessionModelState) string {
	id := strings.TrimSpace(opt.ID)
	lines := []string{"ACP 配置项：" + id}
	if name := strings.TrimSpace(opt.Name); name != "" && name != id {
		lines = append(lines, "名称："+name)
	}
	if category := strings.TrimSpace(opt.Category); category != "" {
		lines = append(lines, "分类："+category)
	}
	if description := strings.TrimSpace(opt.Description); description != "" {
		lines = append(lines, "说明："+description)
	}
	optionType := strings.TrimSpace(opt.Type)
	if optionType == "" {
		optionType = "unknown"
	}
	lines = append(lines, "类型："+optionType)
	current := configOptionValueString(opt.CurrentValue)
	if current == "" {
		current = "未知"
	}
	lines = append(lines, "当前值："+current)
	if len(opt.Options) > 0 {
		lines = append(lines, "", "可选值：")
		modelLoads := modelLoadPercentByID(models)
		for _, option := range flattenConfigOptionValues(opt.Options) {
			value := strings.TrimSpace(option.Value)
			if value == "" {
				continue
			}
			marker := "[ ]"
			if value == configOptionValueString(opt.CurrentValue) {
				marker = "[x]"
			}
			label := configOptionDisplayName(opt, value)
			if label == "" {
				label = value
			}
			line := "- " + marker + " " + label
			if description := cleanConfigOptionDescription(option.Description); description != "" {
				line += " - " + description
			}
			if load := formatModelOptionLoad(option, modelLoads); load != "" {
				line += " - " + load
			}
			lines = append(lines, line)
		}
	}
	lines = append(lines, "", "设置配置项：/config "+id+" <value>")
	return strings.Join(lines, "\n")
}

func configDetailCardWithModelState(opt acp.SessionConfigOption, models *acp.SessionModelState) feishu.ConfigDetailCard {
	id := strings.TrimSpace(opt.ID)
	optionType := strings.TrimSpace(opt.Type)
	if optionType == "" {
		optionType = "unknown"
	}
	current := configOptionValueString(opt.CurrentValue)
	if current == "" {
		current = "未知"
	}
	options := make([]feishu.ConfigOptionValue, 0, len(opt.Options))
	modelLoads := modelLoadPercentByID(models)
	for _, option := range flattenConfigOptionValues(opt.Options) {
		value := strings.TrimSpace(option.Value)
		if value == "" {
			continue
		}
		load := modelLoadPercentPtr(option.Meta)
		if load == nil {
			load = modelLoads[value]
		}
		options = append(options, feishu.ConfigOptionValue{
			Value:       value,
			Name:        strings.TrimSpace(option.Name),
			Description: cleanConfigOptionDescription(option.Description),
			Current:     value == configOptionValueString(opt.CurrentValue),
			LoadPercent: load,
		})
	}
	return feishu.ConfigDetailCard{
		ID:           id,
		Name:         strings.TrimSpace(opt.Name),
		Category:     strings.TrimSpace(opt.Category),
		Description:  strings.TrimSpace(opt.Description),
		Type:         optionType,
		CurrentValue: current,
		Options:      options,
		SetCommand:   "/config " + id + " <value>",
	}
}

func formatModelLoad(meta map[string]any) string {
	percent, ok := acp.TraeModelLoadPercent(meta)
	if !ok {
		return ""
	}
	return fmt.Sprintf("负载 %d%%", percent)
}

func formatModelOptionLoad(option acp.SessionConfigOptionValue, modelLoads map[string]*int) string {
	if load := formatModelLoad(option.Meta); load != "" {
		return load
	}
	if percent := modelLoads[strings.TrimSpace(option.Value)]; percent != nil {
		return fmt.Sprintf("负载 %d%%", *percent)
	}
	return ""
}

func formatCurrentConfigOptionLoad(opt acp.SessionConfigOption, models *acp.SessionModelState) string {
	current := configOptionValueString(opt.CurrentValue)
	if current == "" {
		return ""
	}
	modelLoads := modelLoadPercentByID(models)
	for _, option := range flattenConfigOptionValues(opt.Options) {
		if strings.TrimSpace(option.Value) == current {
			return formatModelOptionLoad(option, modelLoads)
		}
	}
	return ""
}

func cleanConfigOptionDescription(description string) string {
	description = strings.TrimSpace(description)
	switch description {
	case "", ".", "。":
		return ""
	default:
		return description
	}
}

func currentModeDisplay(session Session) string {
	if modeOpt, ok := findModeConfigOption(session); ok {
		current := configOptionValueString(modeOpt.CurrentValue)
		if current != "" {
			return current
		}
	}
	if session.Mode != nil {
		return strings.TrimSpace(session.Mode.CurrentModeID)
	}
	return ""
}

func currentModelDisplay(session Session) string {
	if modelOpt, ok := findModelConfigOption(session); ok {
		current := configOptionValueString(modelOpt.CurrentValue)
		if current != "" {
			return current
		}
	}
	if session.Models != nil {
		return strings.TrimSpace(session.Models.CurrentModelID)
	}
	return ""
}

// currentModelDisplayName 返回适合展示的模型名称。
// 结构化路由显示为“提供方/模型名称”；模型切换、恢复和匹配仍使用 currentModelDisplay。
func currentModelDisplayName(session Session) string {
	current := currentModelDisplay(session)
	if current == "" {
		return ""
	}
	provider, structured := parseStructuredModelValue(current)
	modelName := ""
	if modelOpt, ok := findModelConfigOption(session); ok {
		for _, option := range flattenConfigOptionValues(modelOpt.Options) {
			if option.Value != current {
				continue
			}
			modelName = strings.TrimSpace(option.Name)
			break
		}
	}
	if modelName == "" && session.Models != nil {
		for _, model := range session.Models.AvailableModels {
			if model.ModelID == current {
				modelName = strings.TrimSpace(model.Name)
				break
			}
		}
	}
	if structured {
		if modelName == "" {
			// 第二段通常是 endpoint 等不透明 ID，没有展示名时不要退回该 ID。
			modelName = "未知模型"
		}
		if provider != "" {
			return provider + "/" + modelName
		}
		return modelName
	}
	if modelName != "" {
		return modelName
	}
	return current
}

// parseStructuredModelValue 识别 DSH 等 agent 使用的 [provider, model] 不透明值。
func parseStructuredModelValue(value string) (provider string, ok bool) {
	value = strings.TrimSpace(value)
	if !strings.HasPrefix(value, "[") {
		return "", false
	}
	var parts []string
	if err := json.Unmarshal([]byte(value), &parts); err != nil || len(parts) != 2 {
		return "", false
	}
	return strings.TrimSpace(parts[0]), true
}

func findConfigOption(session Session, id string) (acp.SessionConfigOption, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return acp.SessionConfigOption{}, false
	}
	for _, opt := range session.ConfigOptions {
		if opt.ID == id || strings.EqualFold(opt.ID, id) {
			return opt, true
		}
	}
	for _, opt := range session.ConfigOptions {
		if opt.Category == id || strings.EqualFold(opt.Category, id) {
			return opt, true
		}
	}
	for _, opt := range session.ConfigOptions {
		if opt.Name == id || strings.EqualFold(opt.Name, id) {
			return opt, true
		}
	}
	return acp.SessionConfigOption{}, false
}

func findModeConfigOption(session Session) (acp.SessionConfigOption, bool) {
	for _, opt := range session.ConfigOptions {
		if opt.ID == "mode" || opt.Category == "mode" {
			return opt, true
		}
	}
	return acp.SessionConfigOption{}, false
}

func findModelConfigOption(session Session) (acp.SessionConfigOption, bool) {
	for _, opt := range session.ConfigOptions {
		if opt.ID == "model" || opt.Category == "model" {
			return opt, true
		}
	}
	return acp.SessionConfigOption{}, false
}

func resolveConfigOptionValue(opt acp.SessionConfigOption, target string) (string, bool) {
	target = strings.TrimSpace(target)
	if target == "" {
		return "", false
	}
	if len(opt.Options) == 0 {
		return target, true
	}
	for _, value := range flattenConfigOptionValues(opt.Options) {
		if value.Value == target || strings.EqualFold(value.Name, target) {
			return value.Value, true
		}
	}
	return "", false
}

func resolveModelValue(opt acp.SessionConfigOption, target string) (string, bool) {
	return resolveConfigOptionValue(opt, target)
}

func resolveModeValue(opt acp.SessionConfigOption, target string) (string, bool) {
	return resolveConfigOptionValue(opt, target)
}

func resolveBooleanConfigOptionValue(target string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(target)) {
	case "true", "on", "yes", "y", "1", "enable", "enabled":
		return true, true
	case "false", "off", "no", "n", "0", "disable", "disabled":
		return false, true
	default:
		return false, false
	}
}

func resolveLegacyModeValue(state *acp.SessionModeState, target string) (string, bool) {
	target = strings.TrimSpace(target)
	if target == "" {
		return "", false
	}
	if state == nil || len(state.AvailableModes) == 0 {
		return "", false
	}
	for _, mode := range state.AvailableModes {
		if mode.ModeID == target || strings.EqualFold(mode.Name, target) {
			return mode.ModeID, true
		}
	}
	return "", false
}

func modelValueString(value any) string {
	return configOptionValueString(value)
}

func configOptionValueString(value any) string {
	if value == nil {
		return ""
	}
	switch v := value.(type) {
	case string:
		return strings.TrimSpace(v)
	case fmt.Stringer:
		return strings.TrimSpace(v.String())
	default:
		return strings.TrimSpace(fmt.Sprint(v))
	}
}

func modelOptionName(opt acp.SessionConfigOption, value string) string {
	return configOptionDisplayName(opt, value)
}

func configOptionDisplayName(opt acp.SessionConfigOption, value string) string {
	for _, option := range flattenConfigOptionValues(opt.Options) {
		if option.Value != value {
			continue
		}
		name := strings.TrimSpace(option.Name)
		if name != "" && name != value {
			return name + "（" + value + "）"
		}
		break
	}
	return value
}

func legacyModeDisplayName(state *acp.SessionModeState, value string) string {
	if state == nil {
		return value
	}
	for _, mode := range state.AvailableModes {
		if mode.ModeID != value {
			continue
		}
		name := strings.TrimSpace(mode.Name)
		if name != "" && name != value {
			return name + "（" + value + "）"
		}
		break
	}
	return value
}
