package tasktype

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"os"
	"os/exec"
	"path"
	"regexp"
	"strconv"
	"time"

	"github.com/labulaka521/crocodile/core/utils/resp"
)

var _ TaskRuner = DataCode{}

// DataCode run code
// DataCode结构体，包含任务代码的语言、语言描述和代码内容。
// 它实现了 TaskRuner 接口，
// 用于执行任务代码。
type DataCode struct {
	Lang     Lang   `json:"lang"`                    // 任务代码的语言
	LangDesc string `json:"langdesc" comment:"Lang"` // 任务代码的语言描述
	Code     string `json:"code" comment:"Code"`     // 任务代码的内容
}

// Lang task type lang code
type Lang uint8

const (
	shell Lang = iota + 1
	python3
	golang
	python
	nodejs
	windowsbat
)

// String return Lanf str
// 返回任务代码的语言描述
func (l Lang) String() string {
	switch l {
	case shell:
		return "shell"
	case python:
		return "python"
	case python3:
		return "python3"
	case golang:
		return "golang"
	case nodejs:
		return "nodejs"
	case windowsbat:
		return "windowsbat"
	default:
		return "unknow lang"
	}
}

// getcmd 根据任务代码的语言创建对应的命令
// 返回命令、临时文件路径和错误信息
func getcmd(ctx context.Context, lang Lang, code string) (*exec.Cmd, string, error) {
	switch lang {
	case shell:
		return runshell(ctx, code)
	case python:
		return runpython(ctx, code)
	case python3:
		return runpython3(ctx, code)
	case golang:
		return rungolang(ctx, code)
	case nodejs:
		return runnodejs(ctx, code)
	case windowsbat:
		return runwindowsbat(ctx, code)
	default:
		return nil, "", fmt.Errorf("can not support lang: %d", lang)
	}
}

// Shell
// run shell code
// 执行shell代码，返回shell命令、临时文件路径和错误信息。
func runshell(ctx context.Context, code string) (*exec.Cmd, string, error) {
	shell := os.Getenv("SHELL")
	if shell == "" {
		shell = "/bin/sh"
	}
	tmpfile, err := ioutil.TempFile("", "*.sh")
	if err != nil {
		return nil, "", err
	}
	shellcodepath := tmpfile.Name()
	_, err = tmpfile.WriteString(code)
	if err != nil {
		return nil, "", err
	}

	tmpfile.Sync()
	tmpfile.Close()
	cmd := exec.CommandContext(ctx, shell, shellcodepath)
	return cmd, shellcodepath, nil
}

// Python
// run python code
func runpython(ctx context.Context, code string) (*exec.Cmd, string, error) {
	tmpfile, err := ioutil.TempFile("", "*.py")
	if err != nil {
		return nil, "", err
	}
	pythoncodepath := tmpfile.Name()
	_, err = tmpfile.WriteString(code)
	if err != nil {
		return nil, "", err
	}
	tmpfile.Sync()
	tmpfile.Close()
	cmd := exec.CommandContext(ctx, "python", pythoncodepath)
	return cmd, pythoncodepath, nil
}

// Python3
// run python code
func runpython3(ctx context.Context, code string) (*exec.Cmd, string, error) {
	tmpfile, err := ioutil.TempFile("", "*.py")
	if err != nil {
		return nil, "", err
	}
	python3codepath := tmpfile.Name()
	_, err = tmpfile.WriteString(code)
	if err != nil {
		return nil, "", err
	}
	tmpfile.Sync()
	tmpfile.Close()
	cmd := exec.CommandContext(ctx, "python3", python3codepath)
	return cmd, python3codepath, nil
}

// Javascript
// run python code
// 执行nodejs代码，返回nodejs命令、临时文件路径和错误信息。
func runnodejs(ctx context.Context, code string) (*exec.Cmd, string, error) {
	tmpfile, err := ioutil.TempFile("", "*.js")
	if err != nil {
		return nil, "", err
	}
	nodejscodepath := tmpfile.Name()
	_, err = tmpfile.WriteString(code)
	if err != nil {
		return nil, "", err
	}
	tmpfile.Sync()
	tmpfile.Close()
	cmd := exec.CommandContext(ctx, "node", nodejscodepath)
	return cmd, nodejscodepath, nil
}

// Golang
const (
	modcontent = `module crocodile

go `
	modname   = "go.mod"
	gonamepre = "crocodile_"
)

// run golang code
// 执行golang代码，返回golang命令、临时文件路径和错误信息。
func rungolang(ctx context.Context, code string) (*exec.Cmd, string, error) {
	// golang version must rather equal 1.11
	// GO111MODULE ust be on
	cmd := exec.CommandContext(context.Background(), "go", "version")

	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, "", err
	}

	pattern := `[0-1]\.[0-9]{1,2}`
	re := regexp.MustCompile(pattern)
	goversion := re.FindString(string(out))
	if goversion < "1.11" {
		err := errors.New("go version must rather equal go1.11 and enable go module")
		return nil, "", err
	}
	if os.Getenv("GO111MODULE") != "on" {
		os.Setenv("GO111MODULE", "on")
	}
	modcontent := modcontent + goversion + "\n"

	tmpdir, err := ioutil.TempDir("", "crocodile_")
	if err != nil {
		return nil, "", err
	}

	err = ioutil.WriteFile(path.Join(tmpdir, modname), []byte(modcontent), os.ModePerm)
	if err != nil {
		return nil, "", err
	}
	gonamefile := gonamepre + strconv.FormatInt(time.Now().Unix(), 10) + ".go"
	err = ioutil.WriteFile(path.Join(tmpdir, gonamefile), []byte(code), os.ModePerm)
	if err != nil {
		return nil, "", err
	}

	os.Chdir(tmpdir)

	gocmd := exec.CommandContext(ctx, "go", "run", gonamefile)

	return gocmd, tmpdir, nil
}

// Windows bat
// run bat code
// 执行windows bat代码，返回bat命令、临时文件路径和错误信息。
func runwindowsbat(ctx context.Context, code string) (*exec.Cmd, string, error) {
	tmpfile, err := ioutil.TempFile("", "*.bat")
	if err != nil {
		return nil, "", err
	}
	batcodepath := tmpfile.Name()
	_, err = tmpfile.WriteString(code)
	if err != nil {
		return nil, "", err
	}

	tmpfile.Sync()
	tmpfile.Close()
	cmd := exec.CommandContext(ctx, "cmd", "/C", batcodepath)
	return cmd, batcodepath, nil
}

// Type return task run lang
func (ds DataCode) Type() string {
	return ds.Lang.String()
}

// Run implment TaskRuner
// run shell command
// return io.ReadCloser
// 用于读取任务运行日志和取消任务执行。
func (ds DataCode) Run(ctx context.Context) io.ReadCloser {
	// 创建一个管道，用于读取任务运行日志
	pr, pw := io.Pipe()
	// 异步启动任务的运行,将任务运行日志写入管道中
	//同时主goroutine会等待任务运行完成，将任务运行日志写入管道中
	go func() {
		var (
			exitCode = DefaultExitCode
			err      error
			codepath string
			cmd      *exec.Cmd
		)
		defer pw.Close()
		//任务运行完成后，删除临时文件
		defer func() {
			now := time.Now().Local().Format("2006-01-02 15:04:05: ")
			pw.Write([]byte(fmt.Sprintf("%sTask Run Finished,Return Code:%5d", now, exitCode))) // write exitCode,total 5 byte
			if codepath != "" {
				_ = os.Remove(codepath)
			}
		}()
		//根据任务代码的语言，获取对应的命令,
		cmd, codepath, err = getcmd(ctx, ds.Lang, ds.Code)
		if err != nil {
			pw.Write([]byte(err.Error()))
			return
		}
		cmd.Stdout = pw
		cmd.Stderr = pw
		// 启动任务的运行
		err = cmd.Start()
		if err != nil {
			pw.Write([]byte(err.Error()))
			return
		}

		// 等待任务运行完成
		err = cmd.Wait()
		if err != nil {
			// deal err
			// if context err,will change err to custom msg
			switch ctx.Err() {
			case context.DeadlineExceeded:
				pw.Write([]byte(resp.GetMsg(resp.ErrCtxDeadlineExceeded)))
			case context.Canceled:
				pw.Write([]byte(resp.GetMsg(resp.ErrCtxCanceled)))
			default:
				pw.Write([]byte(err.Error()))
			}

			// try to get the exit code
			if exitError, ok := err.(*exec.ExitError); ok {
				exitCode = exitError.ExitCode()
			}
		} else {
			exitCode = 0
		}

	}()
	// 返回读取任务运行日志的管道
	return pr
}
