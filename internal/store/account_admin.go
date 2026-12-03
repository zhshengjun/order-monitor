package store

import (
	"context"
	"database/sql"
	"errors"
	"math/big"
	"strings"
	"unicode/utf8"

	"modernc.org/sqlite"
)

type AccountInput struct {
	ID                     *int64       `json:"account_id"`
	Name                   string       `json:"name"`
	Key                    string       `json:"api_key"`
	Secret                 string       `json:"api_secret"`
	LeadPortfolioID        *string      `json:"lead_portfolio_id"`
	PositionMarginLimitPct *string      `json:"position_margin_limit_pct"`
	LeadProfile            LeaderDetail `json:"-"`
}

func (s *SQLiteStore) SaveAccount(ctx context.Context, in AccountInput) error {
	return s.saveAccount(ctx, in, nil)
}

// RotateAccountCredentials saves a verified same-account rotation only if the
// credentials used to verify ownership are still current.
func (s *SQLiteStore) RotateAccountCredentials(ctx context.Context, in AccountInput, oldKey, oldSecret string) error {
	if in.ID == nil || strings.TrimSpace(in.Key) == "" || strings.TrimSpace(in.Secret) == "" {
		return InputError("更换密钥需要账户 ID、API Key 和 Secret Key")
	}
	return s.saveAccount(ctx, in, &[2]string{oldKey, oldSecret})
}

func (s *SQLiteStore) saveAccount(ctx context.Context, in AccountInput, previous *[2]string) error {
	name, key, secret := strings.TrimSpace(in.Name), strings.TrimSpace(in.Key), strings.TrimSpace(in.Secret)
	if name == "" || utf8.RuneCountInString(name) > 256 || utf8.RuneCountInString(key) > 256 || utf8.RuneCountInString(secret) > 256 || (key == "") != (secret == "") {
		return InputError("请填写账号名称；更新密钥时须同时填写 API Key 和 Secret Key")
	}
	if in.ID == nil && key == "" {
		return InputError("请填写 API Key 和 Secret Key")
	}
	if in.ID != nil && *in.ID <= 0 {
		return InputError("账号参数错误")
	}
	var limit string
	if in.PositionMarginLimitPct != nil {
		value, err := decimal(*in.PositionMarginLimitPct)
		if err != nil || value.Cmp(big.NewRat(100, 1)) > 0 {
			return InputError("单持仓保证金上限必须为 0～100")
		}
		limit = decimalString(value)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var accountID int64
	if in.ID == nil {
		var result sql.Result
		result, err = tx.ExecContext(ctx, "INSERT INTO futures_accounts(name,api_key,api_secret) VALUES(?,?,?)", name, key, secret)
		if err == nil {
			accountID, err = result.LastInsertId()
		}
	} else {
		id := *in.ID
		accountID = id
		var exists bool
		if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM futures_accounts WHERE id=?)", id).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return InputError("账号不存在")
		}
		if key == "" {
			_, err = tx.ExecContext(ctx, "UPDATE futures_accounts SET name=? WHERE id=?", name, id)
		} else if previous != nil {
			var result sql.Result
			result, err = tx.ExecContext(ctx, "UPDATE futures_accounts SET name=?,api_key=?,api_secret=? WHERE id=? AND api_key=? AND api_secret=?", name, key, secret, id, previous[0], previous[1])
			if err == nil {
				n, countErr := result.RowsAffected()
				if countErr != nil {
					return countErr
				}
				if n == 0 {
					return InputError("账户密钥已变更，请刷新后重试")
				}
			}
		} else {
			if err = canReplaceCredentials(ctx, tx, id); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, "UPDATE futures_accounts SET name=?,api_key=?,api_secret=? WHERE id=?", name, key, secret, id)
		}
	}
	if err == nil && in.LeadPortfolioID != nil {
		portfolio := strings.TrimSpace(*in.LeadPortfolioID)
		switch {
		case portfolio == "":
			_, err = tx.ExecContext(ctx, "DELETE FROM account_lead_profiles WHERE account_id=?", accountID)
		case !ValidLeadPortfolioID(portfolio):
			return InputError("带单组合 ID 必须为 1～30 位数字")
		default:
			_, err = tx.ExecContext(ctx, `INSERT INTO account_lead_profiles(account_id,portfolio_id,avatar_url,current_copy_count,max_copy_count,copy_aum) VALUES(?,?,?,?,?,?)
				ON CONFLICT(account_id) DO UPDATE SET portfolio_id=excluded.portfolio_id,avatar_url=excluded.avatar_url,
				current_copy_count=excluded.current_copy_count,max_copy_count=excluded.max_copy_count,copy_aum=excluded.copy_aum`,
				accountID, portfolio, in.LeadProfile.AvatarURL, in.LeadProfile.CurrentCopyCount, in.LeadProfile.MaxCopyCount, in.LeadProfile.CopyAUM.String())
		}
	}
	if err == nil && limit != "" {
		_, err = tx.ExecContext(ctx, `INSERT INTO account_copy_limits(account_id,position_margin_limit_pct) VALUES(?,?)
			ON CONFLICT(account_id) DO UPDATE SET position_margin_limit_pct=excluded.position_margin_limit_pct`, accountID, limit)
	}
	return finishAccountSave(tx, err)
}

func finishAccountSave(tx *sql.Tx, err error) error {
	var constraint *sqlite.Error
	if errors.As(err, &constraint) && constraint.Code() == 2067 {
		return InputError("账号名称已存在")
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func canReplaceCredentials(ctx context.Context, tx *sql.Tx, id int64) error {
	var manual, active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM manual_closes WHERE account_id=? AND state IN ('submitted','needs_review')),
	EXISTS(SELECT 1 FROM copy_live WHERE account_id=? AND enabled=1 UNION ALL SELECT 1 FROM copy_tasks WHERE account_id=? AND state IN ('pending','submitted'))`, id, id, id).Scan(&manual, &active)
	if err != nil {
		return err
	}
	if manual {
		return InputError("该账户有待确认的手动平仓，无法更换密钥")
	}
	const outstanding = InputError("请先停止跟单并核对未完成订单及跟单持仓，再更换密钥")
	if active {
		return outstanding
	}
	rows, err := tx.QueryContext(ctx, "SELECT quantity FROM copied_positions WHERE account_id=?", id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		q, err := decimal(raw)
		if err != nil {
			return err
		}
		if q.Sign() != 0 {
			return outstanding
		}
	}
	return rows.Err()
}
