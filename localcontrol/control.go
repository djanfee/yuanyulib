package localcontrol

import (
	"math"
	"sync"

	"github.com/shopspring/decimal"
)

type settings struct {
	Configuration  *Configuration
	GameAdjustment *gameConfig
	UserGameConfig userSpecifiedGameConfig
	IsInBlackList  map[string]struct{}
}

type conf struct {
	HistoryData *map[string]playerTotalData
	D           decimal.Decimal
	BaseLogic   *settings
}

type controlService struct {
	Rc         decimal.Decimal // 期望的返奖率(1 - i)
	RealTimeRc decimal.Decimal // 当前实际返奖率
	A          decimal.Decimal // 保底调整
	B          decimal.Decimal // 溢出调整
	Bet        decimal.Decimal
	conf       *conf
}

type controlParams struct {
	Ic  decimal.Decimal // 总输赢
	Vb  decimal.Decimal // 有效投注
	I   decimal.Decimal // 杀率
	Nri decimal.Decimal // 总注单数
	Hp1 decimal.Decimal
	Hp2 decimal.Decimal
	Hp3 decimal.Decimal
	Hp4 decimal.Decimal
}

var (
	usedZero     = decimal.Zero
	usedOne      = decimal.NewFromInt(1)
	usedNegative = decimal.NewFromInt(-1)

	decimalPowMu sync.Mutex
)

func newControlService(conf *conf) *controlService {
	return &controlService{
		conf: conf,
	}
}

func (cs *controlService) SetHistoryData(uid string, award float64, chip float64, D float64) float64 {

	data, ok := (*cs.conf.HistoryData)[uid]
	if !ok {
		data = playerTotalData{}
	}

	// 修改字段
	data.Ic = data.Ic.Add(decimal.NewFromFloat(award))
	data.Vb = data.Vb.Add(decimal.NewFromFloat(chip))
	data.Nri = data.Nri.Add(usedOne)
	data.Icm = data.Ic
	data.Vbm = data.Vb
	data.Nrim = data.Nri

	(*cs.conf.HistoryData)[uid] = data

	cs.conf.D = cs.conf.D.Add(decimal.NewFromFloat(D))
	newD := cs.conf.D.InexactFloat64()

	return newD
}

// Calculate 执行 RTP 计算
func (cs *controlService) Calculate(req *RtpRequest) (*RtpResponse, error) {

	cfg := cs.conf.BaseLogic.Configuration
	cs.Bet = decimal.New(req.BetQuantity, -4)

	// 初始化 Rc
	cs.InitRc()

	// O(1) 黑名单查找
	_, IsInBlackList := cs.conf.BaseLogic.IsInBlackList[req.Uid]

	// 运营杀率调整
	rateList := cs.AdjustRateList(IsInBlackList)

	optAdjuster := &operationalAdjuster{
		Rc:       cs.RealTimeRc,
		RateList: rateList,
	}
	cs.RealTimeRc = optAdjuster.Adjust()

	//利润偏差调整 计算公式rc + A + B
	// 保底调整
	cs.GuaranteedAdjust()
	// 溢出调整
	cs.OverflowAdjust()
	cs.RealTimeRc = cs.RealTimeRc.Add(cs.A.Add(cs.B))

	var userHisData playerTotalData

	if data, ok := (*cs.conf.HistoryData)[req.Uid]; ok {
		userHisData = data
	} else {
		userHisData = playerTotalData{
			Ic:   usedZero,
			Icm:  usedZero,
			Nri:  usedZero,
			Nrim: usedZero,
			Vb:   usedZero,
			Vbm:  usedZero,
		}
	}

	// 历史调整 计算公式rc - A1 - B1
	A1Params := controlParams{
		Ic:  userHisData.Ic,
		Vb:  userHisData.Vb,
		I:   cfg.ProfitMargin,
		Nri: userHisData.Nri,
		Hp1: cfg.AdjustRange,
		Hp2: cfg.BetsTotalAffected,
		Hp3: cfg.AdjustMaximum,
		Hp4: cfg.AdjustMinimum,
	}
	B1Params := controlParams{
		Ic:  userHisData.Icm,
		Vb:  userHisData.Vbm,
		I:   cfg.ProfitMargin,
		Nri: userHisData.Nrim,
		Hp1: cfg.AdjustRangeByMonth,
		Hp2: cfg.BetsTotalAffectedByMonth,
		Hp3: cfg.AdjustMaximumByMonth,
		Hp4: cfg.AdjustMinimumByMonth,
	}
	a1 := cs.HistoryGuaranteedAdjust(A1Params)
	b1 := cs.HistoryGuaranteedAdjust(B1Params)
	cs.RealTimeRc = cs.RealTimeRc.Sub(a1.Add(b1))

	// Rc 调整范围限制 MAX(1−rcli,MIN(1+rcli,rc))
	restrictions := cfg.Restrictions
	mixR := decimal.Min(usedOne.Add(restrictions), cs.RealTimeRc)
	cs.RealTimeRc = decimal.Max(usedOne.Sub(restrictions), mixR)

	// 保底修正
	limitSwitch, guaranteeProfit := cs.FundPoolLimitHandler()

	return &RtpResponse{
		Rc:              cs.RealTimeRc.InexactFloat64(),
		GuaranteeProfit: guaranteeProfit.InexactFloat64(),
		LimitSwitch:     limitSwitch,
		KillRate:        cfg.ProfitMargin.InexactFloat64(),
		GuaranteeCount:  cfg.GuaranteedCount.InexactFloat64(),
	}, nil
}

// InitRc 初始化Rc
func (cs *controlService) InitRc() {
	// 计算公式 rc = 1 - (i)保底调整
	Rc := usedOne.Sub(cs.conf.BaseLogic.Configuration.ProfitMargin)
	cs.Rc = Rc
	cs.RealTimeRc = Rc
}

// AdjustRateList 整理调整杀率列表
func (cs *controlService) AdjustRateList(IsInBlackList bool) map[string][]decimal.Decimal {
	mapping := make(map[decimal.Decimal]struct{})
	// 黑名单
	if _, ok := mapping[cs.conf.BaseLogic.GameAdjustment.BanListKillRate]; !ok && IsInBlackList {
		mapping[cs.conf.BaseLogic.GameAdjustment.BanListKillRate] = struct{}{}
	}
	// 新手
	//if _, ok := mapping[l.GameAdjustment.FirstKillRate]; !ok {
	//	mapping[l.GameAdjustment.FirstKillRate] = struct{}{}
	//}
	// 全局
	if _, ok := mapping[cs.conf.BaseLogic.UserGameConfig.GlobalKillRate]; !ok {
		mapping[cs.conf.BaseLogic.UserGameConfig.GlobalKillRate] = struct{}{}
	}
	// 个人
	if _, ok := mapping[cs.conf.BaseLogic.UserGameConfig.KillRate]; !ok {
		mapping[cs.conf.BaseLogic.UserGameConfig.KillRate] = struct{}{}
	}
	// 按正负值分组
	mapPn := map[string][]decimal.Decimal{"positive": {}, "negative": {}}
	for d := range mapping {
		if d.GreaterThan(usedZero) {
			//positive
			mapPn["positive"] = append(mapPn["positive"], d)
		}
		if d.LessThan(usedZero) {
			mapPn["negative"] = append(mapPn["negative"], d)
		}
	}
	return mapPn
}

// GuaranteedAdjust 保底调整(A)
func (cs *controlService) GuaranteedAdjust() {
	// max(MIN((1+MAX(利润偏差/(保底资金系数*资金池),-1))^保底系数,1),历史调整限制)-1

	// 计算 保底资金系数 * 资金池
	denominator := cs.conf.BaseLogic.Configuration.MinimumFundingCoefficient.Mul(cs.conf.BaseLogic.Configuration.FundPool)

	// 防止除零
	if denominator.Equal(usedZero) {
		return
	}

	// 计算 利润偏差 / (保底资金系数 * 资金池)
	ratio := cs.conf.D.Div(denominator)

	// MAX(ratio, -1)
	maxResult := decimal.Max(ratio, usedNegative)

	// 1 + MAX(...)
	base := usedOne.Add(maxResult)

	// (...)^保底系数 - 幂运算必须用实际值，否则结果错误
	powResult := cs.safePow(base, cs.conf.BaseLogic.Configuration.GuaranteeCoefficient)
	minResult := decimal.Min(powResult, usedOne)

	// MAX(..., 历史调整限制)
	maxFinal := decimal.Max(minResult, cs.conf.BaseLogic.Configuration.HistoricalAdjustmentRestrictions)

	// 结果 - 1
	cs.A = maxFinal.Sub(usedOne).Round(6)
}

func (cs *controlService) safePow(base, exp decimal.Decimal) decimal.Decimal {
	// 整数直接走pow 没必要抢锁
	if exp.IsInteger() {
		return base.Pow(exp)
	}
	decimalPowMu.Lock()
	defer decimalPowMu.Unlock()
	return base.Pow(exp)
}

// OverflowAdjust 溢出调整(B)
func (cs *controlService) OverflowAdjust() {
	// MIN((1+MAX(利润偏差-蓄满值,0)/(溢出资金系数*资金池))^溢出系数,1/(1-杀率)^溢出杀率系数)-1

	// MAX(利润偏差-蓄满值, 0)
	profitDiff := cs.conf.D.Sub(cs.conf.BaseLogic.Configuration.ExcessiveProfit)
	maxProfitDiff := decimal.Max(profitDiff, usedZero)

	// 溢出资金系数 * 资金池
	denominator := cs.conf.BaseLogic.Configuration.CoefficientOfOverflowFunds.Mul(cs.conf.BaseLogic.Configuration.FundPool)
	if denominator.Equal(usedZero) {
		return
	}
	// MAX(...) / 分母
	ratio := maxProfitDiff.Div(denominator)

	// 1 + ratio，万分比形式
	base := usedOne.Add(ratio)

	// (...)^溢出系数 - 幂运算必须用实际值
	// part1 := base.Pow(cs.conf.BaseLogic.Configuration.OverflowCoefficient)
	part1 := cs.safePow(base, cs.conf.BaseLogic.Configuration.OverflowCoefficient)

	// (1-杀率)
	oneMinusMargin := usedOne.Sub(cs.conf.BaseLogic.Configuration.ProfitMargin)
	if oneMinusMargin.Equal(usedZero) {
		return
	}

	// 1 / (1-杀率)
	pTwo := usedOne.Div(oneMinusMargin)

	// 1 / (1-杀率)^溢出杀率系数
	// marginPow := pTwo.Pow(cs.conf.BaseLogic.Configuration.SpilloverProfitCoefficient)
	marginPow := cs.safePow(pTwo, cs.conf.BaseLogic.Configuration.SpilloverProfitCoefficient)
	if marginPow.Equal(usedZero) {
		return
	}

	// MIN(part1, part2) - 1
	minResult := decimal.Min(part1, marginPow)

	cs.B = minResult.Sub(usedOne).Round(6)
}

func (cs *controlService) HistoryGuaranteedAdjust(params controlParams) (result decimal.Decimal) {
	//MAX(MIN((杀率+全量历史总输赢/历史总有效投注)*个体调整强度参数*loghp2(全量历史总注单数+1),调整最大值参数),调整最小值参数)

	// 防止除零
	if params.Vb.IsZero() {
		return usedZero
	}

	// 输赢 / 投注（收益率
	icDivVb := params.Ic.Div(params.Vb)

	// i + ic/vb
	base := params.I.Add(icDivVb)

	// log_hp2(nri + 1) = ln(nri+1) / ln(hp2)
	nrimPlusOne := params.Nri.Add(usedOne)
	hpm2Float := params.Hp2.InexactFloat64()

	var logValue decimal.Decimal
	if hpm2Float > 0 && hpm2Float != 1 && nrimPlusOne.GreaterThan(decimal.Zero) {
		logResult := math.Log(nrimPlusOne.InexactFloat64()) / math.Log(hpm2Float)
		logValue = decimal.NewFromFloat(logResult)
	} else {
		logValue = decimal.Zero
	}

	// (i + ic/vb) × hp1 × log_hp2(nri + 1)
	result = base.Mul(params.Hp1).Mul(logValue)

	// MIN(result, hp3)
	result = decimal.Min(result, params.Hp3)

	// MAX(result, hp4)
	result = decimal.Max(result, params.Hp4)

	return result.Round(6)
}

// FundPoolLimitHandler 资金池限制处理
func (cs *controlService) FundPoolLimitHandler() (bool, decimal.Decimal) {
	limitSwitch := cs.conf.BaseLogic.GameAdjustment.FundPoolLimitSwitch != 0
	fixedSwitch := cs.conf.BaseLogic.GameAdjustment.FundPoolFixedSwitch != 0

	// 两个开关都关闭，直接返回
	if !limitSwitch && !fixedSwitch {
		return false, usedZero
	}

	c := cs.conf.BaseLogic.Configuration.FundPool.Mul(usedNegative)
	var threshold decimal.Decimal

	switch {
	case limitSwitch && fixedSwitch:
		// −c×bdR
		limitThreshold := c.Mul(cs.conf.BaseLogic.Configuration.FundPoolRestrictions)
		// −c+bdC
		fixedThreshold := c.Add(cs.conf.BaseLogic.Configuration.FundPoolCorrection)
		threshold = decimal.Max(limitThreshold, fixedThreshold)
	case limitSwitch:
		// −c×bdR
		threshold = c.Mul(cs.conf.BaseLogic.Configuration.FundPoolRestrictions)
	default:
		// −c+bdC
		threshold = c.Add(cs.conf.BaseLogic.Configuration.FundPoolCorrection)
	}
	// d - b*i - g
	// 原式：d - b*i - g < min(d, c*bdR)
	// d - b*i
	actualProfit := cs.FundPoolLimit()
	// min(d,-c*bdr)
	ProportionalThreshold := decimal.Min(cs.conf.D, threshold)
	// 移项：d - b*i - min(d, c*bdR) < g
	// 等价：g > d - b*i - min(d, c*bdR)
	return limitSwitch, actualProfit.Sub(ProportionalThreshold).Round(2)
}

// FundPoolLimit 资金池按比例限制 d−b×i−g
func (cs *controlService) FundPoolLimit() decimal.Decimal {
	// b * i
	theoreticalProfit := cs.Bet.Mul(cs.conf.BaseLogic.Configuration.ProfitMargin)

	// d - b*i
	actualProfit := cs.conf.D.Sub(theoreticalProfit)
	return actualProfit
}
