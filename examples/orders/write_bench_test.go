package store_test

import (
	"testing"

	a "github.com/mayahiro/aether-go"
	s "github.com/mayahiro/aether-go/examples/orders"
)

func BenchmarkWriteRow(b *testing.B) {
	for _, generated := range []bool{false, true} {
		name := "WriteCollection"
		if generated {
			name = "PutOrder"
		}
		b.Run(name, func(b *testing.B) {
			db, _ := database(b)
			_, err := db.Update("main", func(tx a.WriteTx) error {
				c, err := tx.Table(s.OrderTableID)
				if err != nil {
					return err
				}
				row := s.Order{Key: "order", ID: "id", Amount: 42}
				value := a.RecordBuilder{Values: []any{row.ID, row.Amount, nil, nil}}
				b.ReportAllocs()
				for b.Loop() {
					if generated {
						err = s.PutOrder(tx, row)
					} else {
						err = c.Put([]byte(row.Key), value)
					}
					if err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		})
	}
}
