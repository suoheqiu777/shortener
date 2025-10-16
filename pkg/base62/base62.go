package base62

import (
	"math"
	"strings"
)

//62进制转换的模块

//0-9 a-z A-Z 62个数

//10进制数 转换 62进制数

//如何实现62进制数转换
//为了避免被恶意请求，可以将下面的字符串打乱
var (
	base62Str string
)

func MustInit(bs string) {
	if len(bs) == 0 {
		panic("need base string")
	}
	base62Str = bs
}

// Int2String 十进制数转为62进制数
func Int2String(seq uint64) string {
	if seq == 0 {
		return string(base62Str[0])
	}

	bl := []byte{}
	for seq > 0 {
		mod := seq % 62
		div := seq / 62
		bl = append(bl, base62Str[mod])
		seq = div
	}
	//反转
	return string(reverse(bl))
}

// String2Int 62进制数转为10进制数
func String2Int(s string) (seq uint64) {
	bl := []byte(s)
	bl = reverse(bl)
	for idx, b := range bl {
		base := math.Pow(62, float64(idx))
		seq += uint64(strings.Index(base62Str, string(b))) * uint64(base)
	}
	return seq
}
func reverse(s []byte) []byte {
	for i, j := 0, len(s)-1; i < len(s)/2; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
	return s
}
