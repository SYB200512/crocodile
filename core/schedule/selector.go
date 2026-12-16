package schedule

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/model"
	"github.com/labulaka521/crocodile/core/utils/define"
	"go.uber.org/zap"
)

// Select a next run host

// Next will return next run host
// if Next is nil,because not find valid host
type Next func() *define.Host

func init() {
	rand.Seed(time.Now().UnixNano())
}

// GetRoutePolicy return a type Next, it will return a host
// 作用：根据路由策略获取路由策略函数，返回路由策略函数，路由策略函数用于选择下一个运行主机
func GetRoutePolicy(hgid string, routepolicy define.RoutePolicy) Next {
	switch routepolicy {
	case define.Random:
		return random(hgid)
	case define.RoundRobin:
		return roundRobin(hgid)
	case define.Weight:
		return weight(hgid)
	case define.LeastTask:
		return leastTask(hgid)
	default:
		return defaultRoutePolicy(hgid)
	}
}

// getOnlineHosts return online worker host info
// 作用：根据主机组ID获取在线主机信息，返回在线主机信息列表，如果主机组不存在或主机组中没有在线主机，返回空列表
func getOnlineHosts(hgid string) ([]*define.Host, error) {
	ctx, cancel := context.WithTimeout(context.Background(), config.CoreConf.Server.DB.MaxQueryTime.Duration)
	defer cancel()

	hg, err := model.GetHostGroupByID(ctx, hgid)
	if err != nil {
		return nil, err
	}

	onlinehosts := make([]*define.Host, 0, len(hg.HostsID))
	gethosts, err := model.GetHostByIDS(ctx, hg.HostsID)
	if err != nil {
		log.Error("GetHostByIDS failed", zap.Strings("ids", hg.HostsID), zap.Error(err))
		return nil, err
	}

	for _, host := range gethosts {
		if !host.Online {
			continue
		}
		if host.Stop {
			continue
		}
		onlinehosts = append(onlinehosts, host)
	}
	if len(onlinehosts) == 0 {
		err := fmt.Errorf("can not get valid host from hostgrop %s[%s]", hg.Name, hgid)
		return nil, err
	}
	return onlinehosts, nil

}

var defaultRoutePolicy = random

// random return a Next func,it will random return host
// 选worker的策略：随机选择一个在线主机，作用：随机选择一个在线主机，返回随机选择的主机
func random(hgid string) Next {
	log.Debug("add Next func Random")
	return func() *define.Host {
		//获取在线主机列表，hgid表示主机组ID
		hosts, err := getOnlineHosts(hgid)
		if err != nil {
			log.Error("get online host failed", zap.Error(err))
			// log.Error("get host failed", zap.Error(err))
			return nil
		}
		// 随机选择一个主机
		return hosts[rand.Int()%len(hosts)]
	}
}

// roundRobin return a Next func,it will RoundRobin return host
// 选worker的策略：轮询选择一个主机，作用：轮询选择一个主机，返回轮询选择的主机
func roundRobin(hgid string) Next {
	log.Debug("add Next func RoundRobin")
	var i = rand.Int()
	return func() *define.Host {
		hosts, err := getOnlineHosts(hgid)
		if err != nil {
			log.Error("get online host failed", zap.Error(err))
			return nil
		}
		// 轮询选择一个主机
		host := hosts[i%len(hosts)]
		i++
		return host
	}
}

// weight return a Next Func,it will return host by host weight
// 选worker的策略：根据主机权重选择一个主机，作用：根据主机权重选择一个主机，返回权重选择的主机
func weight(hgid string) Next {
	log.Debug("add Next func Weight")
	return func() *define.Host {
		hosts, err := getOnlineHosts(hgid)
		if err != nil {
			log.Error("get online host failed", zap.Error(err))
			return nil
		}
		allweight := 0

		for _, h := range hosts {
			allweight += h.Weight
		}
		get := rand.Int() % allweight
		pre := 0

		for _, h := range hosts {
			if pre <= get && get < pre+h.Weight {
				return h
			}
			pre += h.Weight
		}
		return nil
	}
}

// leastTask return a Next Func, it will return host by leaset host running task
// 选worker的策略：根据主机运行任务数选择一个主机，作用：根据主机运行任务数选择一个主机，返回选择的主机
// 作用：根据主机运行任务数选择一个主机，返回选择的主机
func leastTask(hgid string) Next {
	log.Debug("add Next func LeastTask")
	return func() *define.Host {
		hosts, err := getOnlineHosts(hgid)
		if err != nil {
			log.Error("get online host failed", zap.Error(err))
			return nil
		}
		// a worker max running tasks 32767
		var lasttotaltasks = int(math.MaxInt16)
		var leasetTask *define.Host
		for _, host := range hosts {
			if len(host.RunningTasks) < lasttotaltasks {
				leasetTask = host
				lasttotaltasks = len(host.RunningTasks)
			}
		}
		return leasetTask
	}
}
