package localcontrol

import "github.com/shopspring/decimal"

// RtpRequest RTP计算请求参数
type RtpRequest struct {
	Gid         int64  // 游戏ID
	Uid         string // 用户ID
	Mid         string // 商户ID
	Currency    string // 货币
	BetQuantity int64  // 投注金额
}

// Configuration 基础配置
type Configuration struct {
	FundPool                         decimal.Decimal `json:"c"`    // 资金池(c)
	ExcessiveProfit                  decimal.Decimal `json:"j"`    // 蓄满值(j)
	ProfitMargin                     decimal.Decimal `json:"i"`    // 杀率(i)
	GuaranteeCoefficient             decimal.Decimal `json:"s"`    // 保底系数(s)
	OverflowCoefficient              decimal.Decimal `json:"u"`    // 溢出系数(u)
	MinimumFundingCoefficient        decimal.Decimal `json:"xs1"`  // 保底资金系数(xs1)
	CoefficientOfOverflowFunds       decimal.Decimal `json:"xs2"`  // 溢出资金系数(xs2)
	SpilloverProfitCoefficient       decimal.Decimal `json:"xs3"`  // 溢出杀率系数(xs3)
	HistoricalAdjustmentRestrictions decimal.Decimal `json:"rd"`   // 历史调整限制(rd)
	AdjustRange                      decimal.Decimal `json:"hp1"`  // 个体调整强度参数(hp1)
	BetsTotalAffected                decimal.Decimal `json:"hp2"`  // 玩家注单总数影响参数(hp2)
	AdjustMaximum                    decimal.Decimal `json:"hp3"`  // 调整最大值参数(hp3)
	AdjustMinimum                    decimal.Decimal `json:"hp4"`  // 调整最小值参数(hp4)
	AdjustRangeByMonth               decimal.Decimal `json:"hpm1"` // 月个人调整力度参数(hpm1)
	BetsTotalAffectedByMonth         decimal.Decimal `json:"hpm2"` // 月玩家注单总数影响参数(hpm2)
	AdjustMaximumByMonth             decimal.Decimal `json:"hpm3"` // 月调整最大值参数(hpm3)
	AdjustMinimumByMonth             decimal.Decimal `json:"hpm4"` // 月调整最小值参数(hpm4)
	FundPoolRestrictions             decimal.Decimal `json:"bdR"`  // 资金池限制(bdR)
	FundPoolCorrection               decimal.Decimal `json:"bdC"`  // 资金池修正(bdc)
	GuaranteedCount                  decimal.Decimal `json:"pdn"`  // 保底次数(pdn)
	Restrictions                     decimal.Decimal `json:"rcil"` // 调整限制(rcil)
}

// userSpecifiedGameConfig 用户指定游戏配置
type userSpecifiedGameConfig struct {
	GlobalKillRate  decimal.Decimal `json:"out_global_kill_rate"` // 全局杀率
	KillRate        decimal.Decimal `json:"out_single_kill_rate"` // 单独杀率
	IncrementUserID int64           `json:"out_uid"`              // 增量用户ID
}

// gameConfig 游戏配置
type gameConfig struct {
	GameID              uint            `json:"game_id"`         // 游戏ID
	GameName            string          `json:"game_name"`       // 游戏名称
	FirstKillRate       decimal.Decimal `json:"new_kill_rate"`   // 新手杀率
	BanListKillRate     decimal.Decimal `json:"black_kill_rate"` // 黑名单杀率
	FundPoolLimitSwitch int64           `json:"fund_pool_ratio"` // 资金池比例限制开关
	FundPoolFixedSwitch int64           `json:"fund_pool_floor"` // 资金池定值限制开关
}

// playerTotalData 玩家总数据
type playerTotalData struct {
	Ic   decimal.Decimal `json:"out_win_total"`   // 玩家总输赢
	Vb   decimal.Decimal `json:"out_bet_total"`   // 玩家总有效投注
	Nri  decimal.Decimal `json:"out_order_total"` // 玩家总注单数
	Icm  decimal.Decimal `json:"out_win_month"`   // 玩家总输赢(月)
	Vbm  decimal.Decimal `json:"out_bet_month"`   // 玩家总有效投注数(月)
	Nrim decimal.Decimal `json:"out_order_month"` // 玩家总注单数(月)
}

type RtpResponse struct {
	Rc              float64
	GuaranteeProfit float64
	LimitSwitch     bool
	KillRate        float64
	GuaranteeCount  float64
}

type controlList struct {
	Currency   string `json:"currency"`
	MerchantID string `json:"merchant_id"`
	UserID     string `json:"user_id"`
}
