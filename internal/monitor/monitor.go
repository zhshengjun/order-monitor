package monitor

import (
	"context"
	"encoding/json"
	"log"
	"order-monitor/internal/exchange"
	"sync"
	"time"
)

type scheduledTarget struct {
	id                           string
	started                      float64
	initialized                  bool
	failures, interval, pageSize int
}

func (s *Service) pollTarget(ctx context.Context, poller LeaderPoller, target *scheduledTarget) (time.Duration, error) {
	if _, err := s.DB().ExecContext(ctx, "INSERT OR IGNORE INTO monitor_start(target,started_at) VALUES(?,?)", target.id, int64(target.started)); err != nil {
		return time.Second, err
	}
	err := poller.PollPortfolio(ctx, target.id, target.pageSize, time.UnixMilli(int64(target.started)), target.initialized)
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	completed := float64(poller.Now().UnixMicro()) / 1e6
	if err != nil {
		delay := min(3600, max(target.interval, 1)*(1<<min(target.failures+1, 6)))
		if _, saveErr := s.DB().ExecContext(ctx, "UPDATE targets SET failures=failures+1,error=?,next_check=? WHERE id=? AND enabled=1", err.Error(), completed+float64(delay), target.id); saveErr != nil {
			return time.Second, saveErr
		}
		target.failures++
		return time.Duration(delay) * time.Second, err
	}
	_, err = s.DB().ExecContext(ctx, "UPDATE targets SET initialized=1,last_check=?,next_check=?,failures=0,error='' WHERE id=? AND enabled=1", completed, completed, target.id)
	if err != nil {
		return time.Second, err
	}
	target.initialized = true
	target.failures = 0
	return 0, nil
}

type leaderWorker struct {
	cancel context.CancelFunc
	done   <-chan struct{}
}

// RunLeaderMonitor dispatches queued fills and starts one polling loop per
// enabled leader. Each leader polls on its own schedule and keeps its own
// history pacing, so a slow leader cannot delay the others.
func (s *Service) RunLeaderMonitor(ctx context.Context, source *exchange.LeaderClient, history *HistoryWorker) {
	comparator, err := NewComparator(s, 4096)
	if err != nil {
		log.Print(err)
		return
	}
	dispatchCtx, stopDispatch := context.WithCancel(ctx)
	dispatchDone := make(chan struct{})
	go func() {
		defer close(dispatchDone)
		for dispatchCtx.Err() == nil {
			dispatched, err := s.DispatchNext(dispatchCtx, time.Now())
			if err != nil && dispatchCtx.Err() == nil {
				log.Printf("订单监听任务失败：%v", err)
			}
			if dispatched && err == nil {
				continue
			}
			select {
			case <-dispatchCtx.Done():
				return
			case <-time.After(200 * time.Millisecond):
			}
		}
	}()
	defer func() { stopDispatch(); <-dispatchDone }()
	detailsDone := make(chan struct{})
	go func() {
		defer close(detailsDone)
		s.runLeaderDetails(dispatchCtx, source)
	}()
	defer func() { stopDispatch(); <-detailsDone }()
	running := map[string]leaderWorker{}
	var workers sync.WaitGroup
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	defer func() {
		stopDispatch()
		workers.Wait()
	}()
	for ctx.Err() == nil {
		s.startLeaderWorkers(ctx, source, history, comparator, running, &workers)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// startLeaderWorkers launches one goroutine per enabled leader that is not
// already running.
func (s *Service) startLeaderWorkers(ctx context.Context, source *exchange.LeaderClient, history *HistoryWorker, comparator *Comparator, running map[string]leaderWorker, workers *sync.WaitGroup) {
	targets, err := s.enabledTargets(ctx)
	if err != nil {
		log.Printf("读取带单员失败：%v", err)
		return
	}
	seen := make(map[string]bool, len(targets))
	for _, target := range targets {
		if target.id == "" {
			continue
		}
		seen[target.id] = true
		if worker, ok := running[target.id]; ok {
			select {
			case <-worker.done:
			default:
				continue
			}
		}
		workerCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		running[target.id] = leaderWorker{cancel: cancel, done: done}
		workers.Add(1)
		go func(target scheduledTarget) {
			defer workers.Done()
			defer close(done)
			poller := LeaderPoller{Source: source, Store: s, Comparator: comparator, Now: time.Now}
			var delay time.Duration
			_ = Poll(workerCtx, func(ctx context.Context) error {
				finish, err := history.beginPoll(ctx, target.id)
				if err != nil {
					delay = 0
					return err
				}
				defer finish()
				delay, err = s.pollTarget(ctx, poller, &target)
				if err != nil && ctx.Err() == nil {
					log.Printf("带单员 %s 轮询失败，%s 后重试：%v", target.id, delay, err)
				}
				return err
			}, func(error) time.Duration { return delay })
		}(target)
	}
	for id, worker := range running {
		if !seen[id] {
			worker.cancel()
			select {
			case <-worker.done:
				delete(running, id)
			default:
			}
		}
	}
}

// enabledTargets lists every enabled leader with its schedule settings.
func (s *Service) enabledTargets(ctx context.Context) ([]scheduledTarget, error) {
	rows, err := s.DB().QueryContext(ctx, `SELECT t.id,COALESCE(m.started_at,(SELECT MIN(l.started_at) FROM copy_live l WHERE l.target_id=t.id AND l.enabled=1),?),
	t.initialized,t.failures,COALESCE(json_extract(settings.value,'$.interval'),5),COALESCE(json_extract(settings.value,'$.page_size'),20)
	FROM targets t LEFT JOIN monitor_start m ON m.target=t.id LEFT JOIN settings ON settings.id=1
	WHERE t.enabled=1 ORDER BY t.id`, float64(time.Now().UnixMilli())/1000)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var targets []scheduledTarget
	for rows.Next() {
		var target scheduledTarget
		if err = rows.Scan(&target.id, &target.started, &target.initialized, &target.failures, &target.interval, &target.pageSize); err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, rows.Err()
}

// Refresh profiles separately so a slow detail request cannot delay order discovery.
func (s *Service) runLeaderDetails(ctx context.Context, source *exchange.LeaderClient) {
	for ctx.Err() == nil {
		portfolios, err := s.leaderDetailPortfolios(ctx)
		if err != nil && ctx.Err() == nil {
			log.Printf("读取带单员详情刷新对象失败：%v", err)
		}
		for _, portfolio := range portfolios {
			if ctx.Err() != nil {
				return
			}
			if err := s.refreshLeaderDetail(ctx, source, portfolio); err != nil && ctx.Err() == nil {
				log.Printf("带单员 %s 详情刷新失败：%v", portfolio, err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Minute):
		}
	}
}

func (s *Service) leaderDetailPortfolios(ctx context.Context) ([]string, error) {
	rows, err := s.DB().QueryContext(ctx, `SELECT id FROM targets WHERE enabled=1
		UNION SELECT portfolio_id FROM account_lead_profiles`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var portfolios []string
	for rows.Next() {
		var portfolio string
		if err := rows.Scan(&portfolio); err != nil {
			return nil, err
		}
		portfolios = append(portfolios, portfolio)
	}
	return portfolios, rows.Err()
}

func (s *Service) refreshLeaderDetail(ctx context.Context, source interface {
	Detail(context.Context, string) (LeaderDetail, error)
}, portfolio string) error {
	detail, err := source.Detail(ctx, portfolio)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	if err := s.SaveLeaderDetail(ctx, portfolio, detail.Name, detail.MarginBalance.String(), raw); err != nil {
		return err
	}
	_, err = s.DB().ExecContext(ctx, `UPDATE account_lead_profiles SET
		current_copy_count=COALESCE(?,current_copy_count),max_copy_count=COALESCE(?,max_copy_count),
		copy_aum=COALESCE(NULLIF(?,''),copy_aum) WHERE portfolio_id=?`,
		detail.CurrentCopyCount, detail.MaxCopyCount, detail.CopyAUM.String(), portfolio)
	return err
}
