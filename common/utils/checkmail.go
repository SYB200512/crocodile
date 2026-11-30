package utils

import (
	"net"
	"regexp"
	"strings"

	"github.com/pkg/errors"
)

// 先设置错误信息变量，方便后续使用
var (
	errBadFormat        = errors.New("invalid format")
	errUnresolvableHost = errors.New("unresolvable smtp host")
	emailRegexp         = regexp.MustCompile("^[a-zA-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$")
)

// 验证邮箱格式是否正确
func validateFormat(email string) error {
	if !emailRegexp.MatchString(email) {
		return errBadFormat
	}
	return nil
}

// 邮箱验证中的“域名能不能收邮件”检查
func validateHost(email string) error {
	_, host := split(email)
	_, err := net.LookupMX(host)
	if err != nil {
		return errUnresolvableHost
	}
	return nil
}

// split 切割邮箱，返回用户名和域名部分
func split(email string) (account, host string) {
	i := strings.LastIndexByte(email, '@')
	account = email[:i]
	host = email[i+1:]
	return
}

// CheckEmail will check a email is valid
// 作用：检查邮箱是否有效，返回 nil 表示邮箱有效，返回错误表示邮箱无效
func CheckEmail(email string) error {
	err := validateFormat(email)
	if err != nil {
		return err
	}
	err = validateHost(email)
	if err != nil {
		return err
	}
	return nil
}
