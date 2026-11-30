package utils

import (
	"golang.org/x/crypto/bcrypt"
)

// GenerateHashPass generate hashpassword by text password
// 作用：根据明文密码生成哈希密码，返回哈希密码的字符串表示
// 注意：哈希密码是不可逆的，不能直接使用哈希密码进行密码验证
func GenerateHashPass(password string) (hashpassword string, err error) {
	var (
		generatepass []byte
	)
	if generatepass, err = bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost); err != nil {
		return hashpassword, err
	}
	hashpassword = string(generatepass)
	return hashpassword, nil
}

// CheckHashPass check hashpassword valid
// 作用：根据哈希密码和明文密码，验证密码是否正确，返回 nil 表示密码正确，返回错误表示密码错误
func CheckHashPass(hashpass string, password string) (err error) {
	if err = bcrypt.CompareHashAndPassword([]byte(hashpass), []byte(password)); err != nil {
		return err
	}
	return nil
}
