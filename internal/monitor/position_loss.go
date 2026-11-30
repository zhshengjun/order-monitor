package monitor

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"time"

	"order-monitor/internal/store"
)

const positionLossThreshold = 60
const positionLossInitialDelay = 3 * time.Minute
const positionLossMaxDelay = 60 * time.Minute

func (s *Service) checkPositionLosses(ctx context.Context, tx *sql.Tx, id int64, name string, positions []riskPosition, now time.Time) error {
	rows, err := store.DashboardRows(ctx, tx,
		"SELECT risk_key,last_alert,delay_ms FROM position_loss_alert_state WHERE account_id=?", id)
	if err != nil {
		return err
	}
	previous := make(map[string]map[string]any, len(rows))
	for _, row := range rows {
		previous[row["risk_key"].(string)] = row
	}
	stamp := now.UnixMilli()
	for _, position := range positions {
		amount, err := signedDecimal(position.Amount)
		if err != nil || amount.Sign() == 0 {
			continue
		}
		side := position.Side
		if side == "BOTH" && amount.Sign() > 0 {
			side = "LONG"
		} else if side == "BOTH" {
			side = "SHORT"
		}
		key := position.Symbol + ":" + side
		pnl, pnlErr := signedDecimal(position.UnrealizedPnL)
		margin, marginErr := signedDecimal(position.InitialMargin)
		if pnlErr != nil || marginErr != nil || margin.Sign() <= 0 {
			// Keep any cooldown when the snapshot cannot establish recovery.
			delete(previous, key)
			continue
		}
		ratio := new(big.Rat).Quo(pnl, margin)
		if ratio.Cmp(big.NewRat(-positionLossThreshold, 100)) >= 0 {
			continue
		}
		old := previous[key]
		delete(previous, key)
		delay := positionLossInitialDelay.Milliseconds()
		if old != nil {
			oldDelay := old["delay_ms"].(int64)
			if stamp-old["last_alert"].(int64) < oldDelay {
				continue
			}
			delay = min(oldDelay*2, positionLossMaxDelay.Milliseconds())
		}
		percent := ratio.Mul(ratio, big.NewRat(100, 1)).FloatString(2)
		message := fmt.Sprintf("%s %s 未实现盈亏比例为 %s%%，亏损已超过 %d%%。请关注仓位并控制风险。", position.Symbol, side, percent, positionLossThreshold)
		if err := s.writeRiskEvent(ctx, tx, id, name, "position_loss", message, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO position_loss_alert_state VALUES(?,?,?,?)", id, key, stamp, delay); err != nil {
			return err
		}
	}
	for key, old := range previous {
		if stamp-old["last_alert"].(int64) < positionLossInitialDelay.Milliseconds() {
			continue
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM position_loss_alert_state WHERE account_id=? AND risk_key=?", id, key); err != nil {
			return err
		}
	}
	return nil
}
