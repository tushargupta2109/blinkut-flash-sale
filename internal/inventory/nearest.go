package inventory

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

const (
	maxDistanceKm = 10 // further away is too slow for a quick delivery
	nearestTries  = 3
)

type Place struct{ Lat, Lng float64 }

type NearestReservation struct {
	Reservation
	DistanceKm float64 `json:"distance_km"`
}

type nearbyStore struct {
	StoreID    string
	DistanceKm float64
}

// StorePlace returns where a store is.
func (s *Store) StorePlace(ctx context.Context, storeID string) (Place, error) {
	var p Place
	err := s.db.QueryRow(ctx, `SELECT lat, lng FROM stores WHERE store_id = $1`, storeID).Scan(&p.Lat, &p.Lng)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, ErrNotFound
	}
	return p, err
}

// nearby lists the closest stores that have enough of a product, nearest first. It takes
// no lock, so a store can be sold out a moment later.
func (s *Store) nearby(ctx context.Context, from Place, productID string, qty int64) ([]nearbyStore, error) {
	rows, err := s.db.Query(ctx, `
		SELECT store_id, km FROM (
			SELECT store_id, 2 * 6371 * asin(least(1, sqrt(
				sin(radians(lat - $1) / 2) ^ 2 +
				cos(radians($1)) * cos(radians(lat)) * sin(radians(lng - $2) / 2) ^ 2))) AS km
			FROM stores JOIN stock USING (store_id)
			WHERE product_id = $3 AND available >= $4
		) AS near
		WHERE km <= $5 ORDER BY km, store_id LIMIT 5`, from.Lat, from.Lng, productID, qty, maxDistanceKm)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[nearbyStore])
}

// ReserveNearest holds units in the closest store that has them. The search is only a
// hint. The hold itself is made by Reserve, so the row lock still decides.
func (b *Batcher) ReserveNearest(ctx context.Context, from Place, productID string, req ReserveRequest) (NearestReservation, error) {
	for range nearestTries {
		stores, err := b.store.nearby(ctx, from, productID, req.Qty)
		if err != nil {
			return NearestReservation{}, err
		}
		if len(stores) == 0 {
			return NearestReservation{}, ErrSoldOut
		}
		for _, st := range stores {
			r, err := b.Reserve(ctx, SKU{StoreID: st.StoreID, ProductID: productID}, req)
			if errors.Is(err, ErrSoldOut) || errors.Is(err, ErrTooFew) {
				continue // someone was faster; try the next store
			}
			return NearestReservation{Reservation: r, DistanceKm: st.DistanceKm}, err
		}
	}
	return NearestReservation{}, ErrBusy
}
