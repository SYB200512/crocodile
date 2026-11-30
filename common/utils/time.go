package utils

import (
	"time"
)

// UnixToStr change int to strc
// 作用：将Unix时间戳转换为字符串表示，格式为"2006-01-02 15:04:05"
func UnixToStr(i int64) string {
	// return time.Unix(i,0).Location().String()
	return time.Unix(i, 0).Local().Format("2006-01-02 15:04:05")

}

// StrToUnix change str to unix
// 作用：将字符串表示的时间转换为Unix时间戳
func StrToUnix(t string) int64 {
	tparse, err := time.Parse("2006-01-02 15:04:05", t)
	if err != nil {
		tparse, err = time.Parse("2006-01-02T15:04:05Z", t)
		if err != nil {
			return 0
		}
	}
	return tparse.Unix()
}
