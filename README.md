# n8n-nodes-n8n-weixin

Connect Weixin direct messages to n8n workflows and AI Agents.

> [!NOTE]
> Targets n8n 2.50.7 with one main process, regular execution mode, and the v1 engine.

> [!WARNING]
> Existing reply connections cannot resume after process restarts or node reloads.

## Features

Two nodes and a terminal login script handle messages, conversations, attachments, and replies.

- **Login**: Run `node scripts/login.mjs` to obtain credentials through terminal QR login without saving them locally.
- **Trigger**: Set a unique command such as `/ai` to select the workflow for subsequent messages from the bound user.
- **Reply**: Choose an immediate acknowledgement or use Respond to Weixin for text, image, file, and video replies through the Trigger's credentials.
- **Attachments**: Download incoming media automatically or on demand.
- **Conversations**: Use `chatInput` and `sessionId` with n8n AI Agent and Memory, and send `/new` to start a new conversation.

## References

- [OpenClaw Weixin](https://github.com/Tencent/openclaw-weixin)
- [n8n community nodes](https://docs.n8n.io/integrations/community-nodes/)
- [n8n AI Agent](https://docs.n8n.io/integrations/builtin/cluster-nodes/root-nodes/n8n-nodes-langchain.agent/)
