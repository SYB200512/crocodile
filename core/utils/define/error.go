package define

//业务错误定义：用户名密码错误，用户被禁止登录，主机主机ID已被其他主机组引用，不能删除，查询不存在的错误
import "fmt"

// ErrUserPass user pass err
type ErrUserPass struct {
	Err error
}

func (u ErrUserPass) Error() string {
	return "username or password error: " + u.Err.Error()
}

// ErrForbid user forbid login err
type ErrForbid struct {
	Name string
}

func (u ErrForbid) Error() string {
	return fmt.Sprintf("user %s forbid login", u.Name)
}

// ErrDelHostID delete host id err
type ErrDelHostID struct {
	ID string
}

//删除主机ID的错误
//主机ID已被其他主机组引用，不能删除
func (u ErrDelHostID) Error() string {
	return fmt.Sprintf("can delete hostid %s, it use by other hostgroup", u.ID)
}

// ErrNotExist query not exist
type ErrNotExist struct {
	Value string
}

//查询不存在的错误
func (u ErrNotExist) Error() string {
	return fmt.Sprintf("value %s is not exist", u.Value)
}
