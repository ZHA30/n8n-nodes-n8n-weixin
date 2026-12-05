import type { ICredentialType, INodeProperties } from 'n8n-workflow';

export class WeixinApi implements ICredentialType {
  name = 'n8nWeixinApi';
  displayName = 'Weixin API';
  icon = 'file:../assets/weixin.svg' as const;
  documentationUrl = 'https://github.com/Tencent/openclaw-weixin';
  properties: INodeProperties[] = [
    { displayName: 'Bot Token', name: 'botToken', type: 'string', typeOptions: { password: true }, default: '', required: true },
    { displayName: 'Bot ID', name: 'botId', type: 'string', default: '', required: true },
    { displayName: 'Bound User ID', name: 'ownerUserId', type: 'string', default: '', required: true, description: 'Copy ownerUserId from the repository login script. Messages are restricted to this user.' },
    { displayName: 'API Base URL', name: 'baseUrl', type: 'string', default: 'https://ilinkai.weixin.qq.com', required: true },
  ];
}
