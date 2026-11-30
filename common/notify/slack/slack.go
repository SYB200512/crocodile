package slack

import (
	"fmt"
	"net/http"
	"time"

	"github.com/labulaka521/crocodile/common/notify"
)

// Slack send conf
// 作用：定义Slack通知配置结构体，包含Slack Webhook URL和HTTP客户端
type Slack struct {
	webhookurl string
	httpclient *http.Client
}

// SendMsg post json data
// 作用：定义Slack通知消息结构体，包含通知内容、渠道、用户名和预文本
type SendMsg struct {
	Text string `json:"text"`
	// Channel string `json:"channel"`
	UserName string `json:"username"`
	// PreText string `json:"pretext"`
}

// NewSlack init
// 作用：初始化Slack通知配置结构体，设置Slack Webhook URL和HTTP客户端超时时间30秒
func NewSlack(webhook string) notify.Sender {
	client := &http.Client{
		Timeout: time.Second * 30,
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
		},
	}
	return &Slack{
		webhookurl: webhook,
		httpclient: client,
	}
}

// Send will send send msg to slack channel
// 作用：发送Slack通知消息到Slack渠道，将通知内容和标题格式化为Slack通知消息格式
func (s *Slack) Send(tos []string, title string, content string) error {
	sendmsg := SendMsg{
		Text: content + "\n" + content,
	}
	resp, err := notify.JSONPost(http.MethodPost, s.webhookurl, sendmsg, s.httpclient)
	if err != nil {
		return err
	}
	if string(resp) != "ok" {
		err := fmt.Errorf("send data to slack failed error:%s", resp)
		return err
	}
	return nil
}
