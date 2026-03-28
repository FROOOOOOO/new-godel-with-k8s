/*
Copyright 2024 The Godel Scheduler Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package scheduler

import (
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	libtypes "github.com/frooooooo/scheduler-lib/types"
)

// podSchedulerAdapter 将 K8s 调度结果适配为 scheduler-lib 的 SchedulerAdapter 接口。
// 每次调度周期创建一个新实例。
type podSchedulerAdapter struct {
	nodeScores   []libtypes.NodeScore
	clusterSize  int
	schedulerID  int
	highPriority bool
	podKey       string
}

func (a *podSchedulerAdapter) GetNodeScores() []libtypes.NodeScore { return a.nodeScores }
func (a *podSchedulerAdapter) GetClusterSize() int                  { return a.clusterSize }
func (a *podSchedulerAdapter) GetSchedulerID() int                  { return a.schedulerID }
func (a *podSchedulerAdapter) IsHighPriorityPod() bool              { return a.highPriority }
func (a *podSchedulerAdapter) GetPodKey() string                    { return a.podKey }

// newPodSchedulerAdapter 从框架打分结果构建适配器
func newPodSchedulerAdapter(
	pod *v1.Pod,
	priorityList framework.NodeScoreList,
	clusterSize int,
	schedulerID int,
) *podSchedulerAdapter {
	// 转换 NodeScoreList → []libtypes.NodeScore
	scores := make([]libtypes.NodeScore, len(priorityList))
	for i, ns := range priorityList {
		scores[i] = libtypes.NodeScore{
			NodeName: ns.Name,
			Score:    ns.Score,
		}
	}

	return &podSchedulerAdapter{
		nodeScores:   scores,
		clusterSize:  clusterSize,
		schedulerID:  schedulerID,
		highPriority: isPodHighPriority(pod),
		podKey:       fmt.Sprintf("%s/%s", pod.Namespace, pod.Name),
	}
}

// isPodHighPriority 判断 Pod 是否为高优先级
func isPodHighPriority(pod *v1.Pod) bool {
	if pod.Spec.Priority != nil && *pod.Spec.Priority >= 1000000 {
		return true
	}
	if pod.Spec.PriorityClassName != "" &&
		(pod.Spec.PriorityClassName == "system-cluster-critical" ||
			pod.Spec.PriorityClassName == "system-node-critical") {
		return true
	}
	return false
}
