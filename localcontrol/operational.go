package localcontrol

import (
	"github.com/shopspring/decimal"
)

type operationalAdjuster struct {
	Rc       decimal.Decimal
	RateList map[string][]decimal.Decimal
}

func (o *operationalAdjuster) Adjust() decimal.Decimal {
	if len(o.RateList) == 0 {
		return decimal.Zero
	}
	var (
		sum      decimal.Decimal
		minSlice decimal.Decimal
		maxSlice decimal.Decimal
	)
	// 运营调整逻辑
	if _, ok := o.RateList["positive"]; !ok {
		maxSlice = decimal.Zero
	} else {
		maxSlice = decimalMaxDecimal(o.RateList["positive"])
	}
	if _, ok := o.RateList["negative"]; !ok {
		minSlice = decimal.Zero
	} else {
		minSlice = decimalMinDecimal(o.RateList["negative"])
	}
	sum = minSlice.Add(maxSlice)
	// 计算公式 rc - rn
	return o.Rc.Sub(sum)
}

func decimalMaxDecimal(slice []decimal.Decimal) decimal.Decimal {
	if len(slice) == 0 {
		return decimal.Zero
	}
	maxes := slice[0]
	for _, v := range slice[1:] {
		if v.GreaterThan(maxes) {
			maxes = v
		}
	}
	return maxes
}

func decimalMinDecimal(slice []decimal.Decimal) decimal.Decimal {
	if len(slice) == 0 {
		return decimal.Zero
	}
	mins := slice[0]
	for _, v := range slice[1:] {
		if v.LessThan(mins) {
			mins = v
		}
	}
	return mins
}
