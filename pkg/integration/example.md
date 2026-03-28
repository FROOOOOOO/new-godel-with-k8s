# 修改 scheduleOne 函数示例
```go
// 在 kubernetes/pkg/scheduler/scheduler.go 中的 scheduleOne 函数修改

func (sched *Scheduler) scheduleOne(ctx context.Context) {
    podInfo := sched.NextPod()
    pod := podInfo.Pod

    // ... 现有的预选优选逻辑 ...
    feasibleNodes, diagnosis, _ := sched.findNodesThatFitPod(ctx, fwk, state, pod)
    priorityList, _ := sched.prioritizeNodes(ctx, fwk, state, pod, feasibleNodes)

    // ========== 修改开始 ==========
    // 使用 ParSync 集成选择多候选
    if sched.parSyncIntegration != nil && sched.parSyncIntegration.IsReady() {
        candidates, err := sched.parSyncIntegration.SelectCandidates(ctx, pod, priorityList)
        if err != nil {
            sched.recordSchedulingFailure(...)
            return
        }

        // 概率性本地状态更新
        sched.parSyncIntegration.UpdateProbabilityState(pod, candidates)

        // 多候选绑定
        err = sched.parSyncIntegration.BindWithCandidates(ctx, pod, candidates)
        if err != nil {
            sched.recordSchedulingFailure(...)
            return
        }
    } else {
        // 原有逻辑
        host, _ := sched.selectHost(priorityList)
        err := sched.bind(ctx, pod, host)
        // ...
    }
    // ========== 修改结束 ==========
}
```

# 部署和使用
```yaml
# 部署示例
apiVersion: apps/v1
kind: Deployment
metadata:
  name: par-scheduler
  namespace: kube-system
spec:
  replicas: 3
  selector:
    matchLabels:
      component: par-scheduler
  template:
    metadata:
      labels:
        component: par-scheduler
    spec:
      containers:
      - name: scheduler
        image: your-registry/par-scheduler:latest
        args:
        - --scheduler-name=$(POD_NAME)
        - --parsync-config=default
        env:
        - name: POD_NAME
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
```

---

这个集成实现的关键点：

1. **Dispatcher 端**：协调器管理所有调度器的注册、分区分配、健康检查
2. **Scheduler 端**：客户端监听配置变更，执行分区同步，上报统计
3. **CRD 通信**：通过 SchedulerAssignment 和 ParSyncConfig 实现配置下发
4. **最小侵入**：通过适配器模式集成到现有调度器，修改点集中