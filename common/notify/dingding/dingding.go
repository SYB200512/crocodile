package dingding

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/labulaka521/crocodile/common/notify"
)

// getsign generate a sign when secure level is needsign
// 作用：生成签名，用于验证请求的来源
// 说明：签名 = 时间戳 + 密钥
// 说明：时间戳 = 当前时间的毫秒数
// 说明：密钥 = 钉钉机器人配置的密钥
func getsign(secret string, now string) string {
	//signstr = 时间戳 + 密钥
	signstr := now + "\n" + secret
	// HmacSHA256 算法: 对signstr进行HmacSHA256签名，密钥为密钥
	h := hmac.New(sha256.New, []byte(secret))
	// 计算签名
	_, _ = h.Write([]byte(signstr))
	// 签名
	hm := h.Sum(nil)
	// Base64 encode: 对签名进行Base64编码
	b := base64.StdEncoding.EncodeToString(hm)
	// urlEncode: 对签名进行URL编码，确保签名可以安全地包含在URL中使用
	sign := url.QueryEscape(b)
	return sign
}

// Secrue dingding secrue setting
// pls reading https://ding-doc.dingtalk.com/doc#/serverapi2/qf2nxq
// 作用：设置钉钉机器人的安全等级
type Secrue uint

const (
	// CustomKey Custom keywords
	CustomKey Secrue = iota + 1
	// Sign need sign up
	Sign
	// IPCdir IP addres
	IPCdir
)

// Ding dingding alarm conf
// 作用：定义钉钉机器人的配置，包括消息类型、Webhook URL、安全等级和密钥
type Ding struct {
	MsgType    string // text
	webhookurl string
	sl         Secrue
	secret     string
}

// Result post resp
// 作用：定义钉钉机器人的响应结构，包含错误码和错误信息
type Result struct {
	ErrCode int    `json:"errcode"`
	ErrMsg  string `json:"errmsg"`
}

// Text结构体，包含消息内容
type text struct {
	Content string `json:"content"`
}

// At结构体，包含@的手机号列表和是否@所有成员
type at struct {
	AtMobiles []string `json:"atMobiles"`
	IsAtAll   bool     `json:"isAtAll"`
}

// SendMsg post json data
// 作用：定义钉钉机器人的发送消息结构，包含消息类型、文本内容和@的手机号列表和是否@所有成员
type SendMsg struct {
	MsgType string `json:"msgtype"`
	Text    text   `json:"text"`
	At      at     `json:"at"`
}

// NewDing init a Dingding send conf
// 作用：初始化钉钉机器人的发送配置
func NewDing(webhookurl string, sl Secrue, secret string) notify.Sender {
	d := Ding{
		webhookurl: webhookurl,
		MsgType:    "text",
		sl:         sl,
		secret:     secret,
	}

	return &d
}

// Send to notify tos is phone number
// 绑定*Ding结构体的Send方法，用于发送通知，直接向目标手机号发送钉钉文本消息
func (d *Ding) Send(tos []string, title string, content string) error {
	var requrl = d.webhookurl
	if d.sl == Sign {
		now := strconv.FormatInt(time.Now().UnixNano()/1e6, 10)
		sign := getsign(d.secret, now)
		requrl += fmt.Sprintf("&timestamp=%s&sign=%s", now, sign)
	}
	sendmsg := SendMsg{
		MsgType: "text",
		Text: text{
			Content: title + "\n" + content + "\n",
		},
		At: at{
			AtMobiles: tos,
			IsAtAll:   false,
		},
	}

	resp, err := notify.JSONPost(http.MethodPost, requrl, sendmsg, http.DefaultClient)
	if err != nil {
		return err
	}
	res := Result{}
	err = json.Unmarshal(resp, &res)
	if err != nil {
		return err
	}
	if res.ErrCode != 0 {
		return fmt.Errorf("errmsg: %s errcode: %d", res.ErrMsg, res.ErrCode)
	}
	return nil
}
