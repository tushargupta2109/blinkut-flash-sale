package inventory

import (
	"cmp"
	"context"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	salesWindow  = 30 * time.Minute // how far back we look for the speed of sales
	restockCover = time.Hour        // how long the new units should last
	// A burst of a few sales in one second says little, so never divide by less.
	shortestSpan = 5 * time.Minute
	maxRestock   = 50
)

type Restock struct {
	SKU
	Available      int64   `json:"available"`
	SoldRecently   int64   `json:"sold_recently"`
	SoldPerHour    float64 `json:"sold_per_hour"`
	MinutesLeft    float64 `json:"minutes_left"` // until it is sold out at this speed
	SuggestedUnits int64   `json:"suggested_units"`
}

// recentSales is what one product sold inside the sales window.
type recentSales struct {
	StoreID, ProductID string
	Available, Sold    int64
	First, Last        time.Time
}

// Restock says which products will run out within the hour, most urgent first. An empty
// storeID means all stores.
func (s *Store) Restock(ctx context.Context, storeID string) ([]Restock, error) {
	rows, err := s.db.Query(ctx, `
		SELECT store_id, product_id, st.available, sum(r.qty)::bigint, min(r.created_at), max(r.created_at)
		FROM reservations r JOIN stock st USING (store_id, product_id)
		WHERE r.status = 'CONFIRMED' AND r.created_at > now() - $1::interval AND ($2 = '' OR store_id = $2)
		GROUP BY store_id, product_id, st.available`, salesWindow, storeID)
	if err != nil {
		return nil, err
	}
	sales, err := pgx.CollectRows(rows, pgx.RowToStructByPos[recentSales])
	if err != nil {
		return nil, err
	}
	return suggest(sales), nil
}

func suggest(sales []recentSales) []Restock {
	list := []Restock{}
	for _, s := range sales {
		span := salesWindow
		if s.Available == 0 {
			// It stopped selling because it was gone, not because nobody wanted it. So
			// only the time in which it did sell counts.
			span = max(s.Last.Sub(s.First), shortestSpan)
		}
		perHour := float64(s.Sold) / span.Hours()
		need := int64(math.Ceil(perHour*restockCover.Hours())) - s.Available
		if need <= 0 {
			continue
		}
		list = append(list, Restock{
			SKU: SKU{StoreID: s.StoreID, ProductID: s.ProductID}, Available: s.Available, SoldRecently: s.Sold,
			SoldPerHour: math.Round(perHour*10) / 10, MinutesLeft: math.Round(float64(s.Available) / perHour * 60),
			SuggestedUnits: need,
		})
	}
	slices.SortFunc(list, func(a, b Restock) int {
		return cmp.Or(cmp.Compare(a.MinutesLeft, b.MinutesLeft), cmp.Compare(b.SoldPerHour, a.SoldPerHour),
			cmp.Compare(a.StoreID, b.StoreID), cmp.Compare(a.ProductID, b.ProductID))
	})
	return list[:min(len(list), maxRestock)]
}
