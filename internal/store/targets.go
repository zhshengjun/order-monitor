package store

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"

	"order-monitor/internal/exchange"
	"regexp"
	"slices"
	"time"
)

var portfolioID = regexp.MustCompile(`^[0-9]{1,30}$`)

func ValidLeadPortfolioID(id string) bool { return portfolioID.MatchString(id) }

func (s *SQLiteStore) AddTarget(ctx context.Context, c *exchange.LeaderClient, id string, now time.Time) error {
	if !ValidLeadPortfolioID(id) {
		return InputError("组合 ID 格式错误")
	}
	var data json.RawMessage
	var detail LeaderDetail
	var detailErr error
	check := func() error {
		detailErr = json.Unmarshal(data, &detail)
		if detailErr != nil {
			return InputError("带单员详情响应字段格式异常")
		}
		if detail.ID != id || detail.MarginBalance == "" {
			detailErr = InputError("详情缺少组合 ID 或余额")
		}
		return detailErr
	}
	if err := c.Request(ctx, "lead-portfolio/detail?"+url.Values{"portfolioId": {id}}.Encode(), nil, &data, check); err != nil {
		return err
	}
	if err := check(); err != nil {
		return detailErr
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO targets(id,name,detail) VALUES(?,?,?)", id, detail.Name, string(data)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE targets SET balance=?,balance_time=? WHERE id=?", detail.MarginBalance.String(), now.UnixMilli(), id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO monitor_start VALUES(?,?)", id, now.UnixMilli()); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStore) Reorder(ctx context.Context, kind, item, relative, side string) error {
	if (kind != "targets" && kind != "accounts") || (side != "before" && side != "after") {
		return InputError("排序参数无效")
	}
	if !portfolioID.MatchString(item) || !portfolioID.MatchString(relative) {
		return InputError("排序对象无效")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	query := dashboardQueries["targets"]
	if kind == "accounts" {
		query = dashboardQueries["futures_accounts"]
	}
	rows, err := dashboardRows(ctx, tx, query)
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, fmt.Sprint(row["id"]))
	}
	i := slices.Index(ids, item)
	if i < 0 || !slices.Contains(ids, relative) {
		return InputError("排序对象不存在，请刷新后重试")
	}
	if item == relative {
		return tx.Commit()
	}
	ids = slices.Delete(ids, i, i+1)
	at := slices.Index(ids, relative)
	if side == "after" {
		at++
	}
	ids = slices.Insert(ids, at, item)
	if _, err = tx.ExecContext(ctx, "DELETE FROM display_order WHERE kind=?", kind); err != nil {
		return err
	}
	for i, id := range ids {
		if _, err = tx.ExecContext(ctx, "INSERT INTO display_order VALUES(?,?,?)", kind, id, i); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// SaveLeaderDetail refreshes the cached leader detail and margin balance. A
// failure keeps the previous values.
func (s *SQLiteStore) SaveLeaderDetail(ctx context.Context, id, name, balance string, detail []byte) error {
	if name == "" {
		return nil
	}
	_, err := s.DB().ExecContext(ctx, "UPDATE targets SET name=?,balance=?,balance_time=?,detail=? WHERE id=?", name, balance, time.Now().UnixMilli(), string(detail), id)
	return err
}

// LeaderBalance returns the last saved balance and when it was fetched.
func (s *SQLiteStore) LeaderBalance(ctx context.Context, id string) (string, int64, error) {
	var balance string
	var fetched int64
	err := s.DB().QueryRowContext(ctx, "SELECT COALESCE(balance,''),balance_time FROM targets WHERE id=?", id).Scan(&balance, &fetched)
	return balance, fetched, err
}
