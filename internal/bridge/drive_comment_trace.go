package bridge

import (
	"context"
	"log/slog"
	"strings"

	"github.com/youthlin/lark-acp-bridge/internal/feishu"
)

const (
	driveCommentStreamCardRunning   = "云文档评论处理中"
	driveCommentStreamCardCompleted = "云文档评论处理完成"
	driveCommentStreamCardResult    = "云文档评论处理结果"
	driveCommentStreamCardFooter    = "本卡片展示实时执行过程，最终结果将回复原评论；直接回复本消息仅在群内继续对话，不会写回评论。"
	driveCommentQuoteMaxRunes       = 30
	driveCommentTextMaxRunes        = 100
)

type driveCommentTraceSink struct {
	message feishu.Message
	cwd     string
	comment feishu.DriveComment
	show    ChatConfig
	store   *SessionStore
	starter scheduledTaskStreamStarter

	stream *promptCardStream
	chunks *promptChunkAccumulator
}

func (s *driveCommentTraceSink) OnUpdate(ctx context.Context, result TriggerResult) error {
	stream := s.ensureStream(ctx, result)
	if stream == nil {
		return nil
	}
	stream.updatePromptStatusFromUpdate(result.Update)
	if chunk, ok := promptUpdateChunk(result.Update); ok {
		if chunk.FinalBoundary {
			s.chunks.markFinalBoundary()
		}
		s.chunks.add(chunk)
		return nil
	}
	if isFinalTextBoundaryUpdateKind(promptUpdateKind(result.Update)) {
		s.chunks.markFinalBoundary()
	} else {
		s.chunks.finishStream()
	}
	stream.updatePromptUpdate(result.Update)
	return nil
}

func (s *driveCommentTraceSink) OnComplete(ctx context.Context, result TriggerResult) error {
	text := strings.TrimSpace(result.Text)
	explicitEmpty := result.TextSet && text == ""
	if text == "" && !explicitEmpty {
		text = "云文档评论已完成，但没有返回文本。"
	}
	if stream := s.ensureStream(ctx, result); stream != nil {
		finalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), promptCardFinalUpdateLimit)
		defer cancel()
		if s.chunks != nil {
			s.chunks.close()
		}
		if text != "" {
			stream.setFinalTextWithContext(finalCtx, text)
		}
		stream.updatePromptStatusFromResultWithContext(finalCtx, result.ACPResult)
		stream.updatePromptResultWithContext(finalCtx, result.ACPResult)
		stream.finishPromptStatusWithContext(finalCtx, result.ACPResult.StopReason)
		stream.updateMetaWithContext(finalCtx, s.streamCardMetaWithTitle(driveCommentStreamCardCompleted))
		stream.closeWithContext(finalCtx)
	}
	return nil
}

func (s *driveCommentTraceSink) OnError(ctx context.Context, result TriggerResult) error {
	text := "云文档评论处理失败"
	if result.Err != nil {
		text += "：" + result.Err.Error()
	}
	if stream := s.ensureStream(ctx, result); stream != nil {
		finalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), promptCardFinalUpdateLimit)
		defer cancel()
		if s.chunks != nil {
			s.chunks.close()
		}
		stream.updateProcessMessageWithContext(finalCtx, text)
		stream.failPromptStatusWithContext(finalCtx)
		stream.updateMetaWithContext(finalCtx, s.streamCardMetaWithTitle(driveCommentStreamCardResult))
		stream.closeWithContext(finalCtx)
	}
	return nil
}

func (s *driveCommentTraceSink) ensureStream(ctx context.Context, result TriggerResult) *promptCardStream {
	if s.stream != nil {
		return s.stream
	}
	if s.starter == nil || strings.TrimSpace(s.message.ChatID) == "" {
		return nil
	}
	session := result.Session
	if strings.TrimSpace(session.Cwd) == "" {
		session.Cwd = s.cwd
	}
	message := s.traceMessage(result.Session.Key)
	stream := newPromptCardStream(ctx, message, session, s.show, streamCardStarterFunc(s.starter))
	stream.setSessionStore(s.store)
	stream.setProcessMessageID(result.Request.TraceMessageID)
	stream.setInitialMeta(s.streamCardMeta())
	card := stream.ensureCardWithContext(ctx)
	if card == nil {
		return nil
	}
	s.stream = stream
	s.chunks = newPromptChunkAccumulator(stream)
	s.bindStreamMessage(ctx, result, card.Message())
	return stream
}

func (s *driveCommentTraceSink) traceMessage(sessionKey SessionKey) feishu.Message {
	message := s.message
	if s.store == nil {
		return message
	}
	binding, ok := s.store.FirstMessageForSession(message.BotID, message.ChatID, sessionKey)
	if !ok {
		return message
	}
	message.MessageID = binding.MessageID
	message.ForceReplyInThread = true
	return message
}

func (s *driveCommentTraceSink) streamCardMeta() feishu.StreamCardMeta {
	return s.streamCardMetaWithTitle(driveCommentStreamCardRunning)
}

func (s *driveCommentTraceSink) streamCardMetaWithTitle(title string) feishu.StreamCardMeta {
	return feishu.StreamCardMeta{
		Title:          title,
		Metadata:       driveCommentStreamCardMetadata(s.comment),
		Footer:         driveCommentStreamCardFooter,
		HideHeaderIcon: true,
	}
}

func driveCommentStreamCardMetadata(comment feishu.DriveComment) string {
	comment = comment.Normalized()
	lines := make([]string, 0, 3)
	if comment.Quote != "" {
		lines = append(lines, "**引用文本：** "+truncateRunes(comment.Quote, driveCommentQuoteMaxRunes))
	}
	if text := driveCommentUserText(comment); text != "" {
		lines = append(lines, "**评论内容：** "+truncateRunes(text, driveCommentTextMaxRunes))
	}
	if comment.DocumentURL != "" {
		lines = append(lines, "**文档链接：** "+comment.DocumentURL)
	}
	return strings.Join(lines, "\n")
}

func (s *driveCommentTraceSink) bindStreamMessage(ctx context.Context, result TriggerResult, sent feishu.SentMessage) {
	if s.store == nil || strings.TrimSpace(sent.MessageID) == "" {
		return
	}
	chatID := firstNonEmpty(sent.ChatID, s.message.ChatID)
	if strings.TrimSpace(chatID) == "" {
		return
	}
	if _, err := s.store.BindMessageToSession(MessageSessionBinding{
		BotID:      result.Request.BotID,
		ChatID:     chatID,
		MessageID:  sent.MessageID,
		SessionKey: result.Session.Key,
	}); err != nil {
		slog.WarnContext(ctx, "保存云文档评论处理过程消息会话绑定失败", "message_id", sent.MessageID, "session", result.Session.ACPSessionID, "错误", err)
	}
}
