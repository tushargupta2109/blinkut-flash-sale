package inventory

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func addStore(t *testing.T, s *Store, id string, lat, lng float64, units int64) {
	t.Helper()
	if _, err := s.db.Exec(t.Context(), `INSERT INTO stores VALUES ($1, $2, $3)`, id, lat, lng); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetStock(t.Context(), SKU{id, "p1"}, units); err != nil {
		t.Fatal(err)
	}
}

func TestNearestStoreWithStock(t *testing.T) {
	s := newStore(t, time.Minute)
	b := NewBatcher(t.Context(), s)
	// 0.01 degrees of latitude is about 1.1 km.
	addStore(t, s, "empty", 12.970, 77.59, 0)
	addStore(t, s, "near", 12.980, 77.59, 20)
	addStore(t, s, "next", 12.990, 77.59, 30)
	addStore(t, s, "far", 13.200, 77.59, 100)
	from, err := s.StorePlace(t.Context(), "empty")
	if err != nil {
		t.Fatal(err)
	}
	r, err := b.ReserveNearest(t.Context(), from, "p1", ReserveRequest{UserID: "u", Qty: 1})
	if err != nil || r.StoreID != "near" || r.DistanceKm < 1.0 || r.DistanceKm > 1.2 {
		t.Fatalf("got %+v, %v", r, err)
	}

	// A crowd empties both stores in reach, and nothing more.
	var held, soldOut atomic.Int64
	var wg sync.WaitGroup
	for range 200 {
		spawn(&wg, func() {
			_, err := b.ReserveNearest(t.Context(), from, "p1", ReserveRequest{UserID: "u", Qty: 1})
			switch {
			case err == nil:
				held.Add(1)
			case errors.Is(err, ErrSoldOut):
				soldOut.Add(1)
			default:
				t.Errorf("reserve: %v", err)
			}
		})
	}
	wg.Wait()
	if held.Load() != 49 || soldOut.Load() != 151 {
		t.Fatalf("%d held and %d sold out, want 49 and 151", held.Load(), soldOut.Load())
	}
	wantStock(t, s, SKU{"near", "p1"}, 0, 20, 0)
	wantStock(t, s, SKU{"next", "p1"}, 0, 30, 0)
	wantStock(t, s, SKU{"far", "p1"}, 100, 0, 0)
}

func TestSuggest(t *testing.T) {
	now := time.Now()
	sale := func(product string, available, sold int64, first, last time.Duration) recentSales {
		return recentSales{"s1", product, available, sold, now.Add(-first), now.Add(-last)}
	}
	got := suggest([]recentSales{
		sale("plenty", 100, 10, 29*time.Minute, 0),          // 20 an hour, and 100 left
		sale("low", 10, 30, 29*time.Minute, 0),              // 60 an hour, and 10 left
		sale("gone", 0, 30, 25*time.Minute, 15*time.Minute), // sold 30 in 10 minutes, then empty
		sale("one", 0, 1, 20*time.Minute, 20*time.Minute),   // a single sale is not a rush
	})
	want := []Restock{
		{SKU: SKU{"s1", "gone"}, SoldRecently: 30, SoldPerHour: 180, SuggestedUnits: 180},
		{SKU: SKU{"s1", "one"}, SoldRecently: 1, SoldPerHour: 12, SuggestedUnits: 12},
		{SKU: SKU{"s1", "low"}, Available: 10, SoldRecently: 30, SoldPerHour: 60, MinutesLeft: 10, SuggestedUnits: 50},
	}
	if len(got) != len(want) {
		t.Fatalf("got %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("suggestion %d is %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestRestockCountsOnlyPaidSales(t *testing.T) {
	s := newStore(t, time.Minute)
	sku := newSKU(t, s, 10)
	hold(t, s, sku, 1) // not paid
	if _, err := s.Confirm(t.Context(), hold(t, s, sku, 8)); err != nil {
		t.Fatal(err)
	}
	got, err := s.Restock(t.Context(), sku.StoreID)
	if err != nil || len(got) != 1 || got[0].SoldRecently != 8 || got[0].Available != 1 || got[0].SuggestedUnits != 15 {
		t.Fatalf("got %+v, %v", got, err)
	}
	if got, err := s.Restock(t.Context(), "another-store"); err != nil || len(got) != 0 {
		t.Fatalf("another store got %+v, %v", got, err)
	}
}
