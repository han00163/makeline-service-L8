package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/url"
	"strconv"
	"time"

	_ "github.com/microsoft/go-mssqldb" // registers the "sqlserver" driver
	"github.com/microsoft/go-mssqldb/azuread"
)

// SqlOrderRepo stores orders in Azure SQL Database.
// Tables (see database/schema.sql in the main project repo):
//
//	dbo.orders      (order_id, customer_id, status, placed_at, fulfilled_at)
//	dbo.order_items (order_item_id, order_id, product_id, quantity, price)
type SqlOrderRepo struct {
	db *sql.DB
}

const (
	sqlQueryTimeout = 30 * time.Second

	// The free / serverless database auto-pauses. The first connection after a
	// pause wakes it up, which can take up to about a minute, so we retry.
	sqlStartupRetries  = 12
	sqlStartupInterval = 10 * time.Second
)

// NewSqlOrderRepo connects to Azure SQL.
//
// Authentication:
//   - If username and password are given, SQL authentication is used.
//   - Otherwise Microsoft Entra ID is used through DefaultAzureCredential:
//     workload identity when running in AKS, or your `az login` when testing locally.
func NewSqlOrderRepo(server string, database string, username string, password string) (*SqlOrderRepo, error) {
	query := url.Values{}
	query.Add("database", database)
	query.Add("encrypt", "true")

	connURL := &url.URL{
		Scheme: "sqlserver",
		Host:   fmt.Sprintf("%s:1433", server),
	}

	driverName := "sqlserver"
	if username != "" && password != "" {
		log.Printf("Connecting to Azure SQL with SQL authentication")
		connURL.User = url.UserPassword(username, password)
	} else {
		log.Printf("Connecting to Azure SQL with Microsoft Entra ID (DefaultAzureCredential)")
		query.Add("fedauth", "ActiveDirectoryDefault")
		driverName = azuread.DriverName
	}
	connURL.RawQuery = query.Encode()

	db, err := sql.Open(driverName, connURL.String())
	if err != nil {
		return nil, fmt.Errorf("failed to open Azure SQL connection: %w", err)
	}
	db.SetMaxOpenConns(5)
	db.SetConnMaxIdleTime(5 * time.Minute)

	// Wait for the database to be reachable (it may be resuming from auto-pause).
	for attempt := 1; attempt <= sqlStartupRetries; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), sqlQueryTimeout)
		err = db.PingContext(ctx)
		cancel()
		if err == nil {
			log.Printf("Connected to Azure SQL database %s on %s", database, server)
			return &SqlOrderRepo{db}, nil
		}
		log.Printf("Azure SQL not reachable yet (attempt %d/%d): %s", attempt, sqlStartupRetries, err)
		time.Sleep(sqlStartupInterval)
	}

	db.Close()
	return nil, fmt.Errorf("could not connect to Azure SQL: %w", err)
}

// selectOrdersSQL returns one row per order item (or one row with NULL item
// columns for an order without items). scanOrders groups the rows into orders.
const selectOrdersSQL = `
SELECT o.order_id, o.customer_id, o.status, o.placed_at, o.fulfilled_at,
       i.product_id, i.quantity, i.price
FROM dbo.orders AS o
LEFT JOIN dbo.order_items AS i ON i.order_id = o.order_id`

func (r *SqlOrderRepo) GetPendingOrders() ([]Order, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sqlQueryTimeout)
	defer cancel()

	rows, err := r.db.QueryContext(ctx,
		selectOrdersSQL+` WHERE o.status = @status ORDER BY o.order_id, i.order_item_id`,
		sql.Named("status", int(Pending)))
	if err != nil {
		log.Printf("Failed to query pending orders: %s", err)
		return nil, err
	}
	defer rows.Close()

	return scanOrders(rows)
}

func (r *SqlOrderRepo) GetOrder(id string) (Order, error) {
	orderID, err := strconv.Atoi(id)
	if err != nil {
		return Order{}, fmt.Errorf("invalid order id %q: %w", id, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), sqlQueryTimeout)
	defer cancel()

	rows, err := r.db.QueryContext(ctx,
		selectOrdersSQL+` WHERE o.order_id = @orderId ORDER BY i.order_item_id`,
		sql.Named("orderId", orderID))
	if err != nil {
		log.Printf("Failed to query order %d: %s", orderID, err)
		return Order{}, err
	}
	defer rows.Close()

	orders, err := scanOrders(rows)
	if err != nil {
		return Order{}, err
	}
	if len(orders) == 0 {
		return Order{}, fmt.Errorf("order %d not found", orderID)
	}
	return orders[0], nil
}

// InsertOrders saves each order and its items in one transaction per order,
// so an order is never saved without its items. SQL assigns the order_id.
func (r *SqlOrderRepo) InsertOrders(orders []Order) error {
	if len(orders) == 0 {
		log.Printf("No orders to insert into database")
		return nil
	}

	for i := range orders {
		orderID, err := r.insertOrder(orders[i])
		if err != nil {
			log.Printf("Failed to insert order for customer %s: %s", orders[i].CustomerID, err)
			return err
		}
		orders[i].OrderID = strconv.Itoa(orderID)
	}

	log.Printf("Inserted %d orders into Azure SQL", len(orders))
	return nil
}

func (r *SqlOrderRepo) insertOrder(order Order) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sqlQueryTimeout)
	defer cancel()

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() // no effect after a successful Commit

	placedAt := order.PlacedAt.UTC()
	if order.PlacedAt.IsZero() {
		placedAt = time.Now().UTC()
	}

	var orderID int
	err = tx.QueryRowContext(ctx, `
INSERT INTO dbo.orders (customer_id, status, placed_at)
OUTPUT INSERTED.order_id
VALUES (@customerId, @status, @placedAt)`,
		sql.Named("customerId", order.CustomerID),
		sql.Named("status", int(order.Status)),
		sql.Named("placedAt", placedAt), // UTC; stored in a DATETIME2 column
	).Scan(&orderID)
	if err != nil {
		return 0, err
	}

	for _, item := range order.Items {
		_, err = tx.ExecContext(ctx, `
INSERT INTO dbo.order_items (order_id, product_id, quantity, price)
VALUES (@orderId, @productId, @quantity, @price)`,
			sql.Named("orderId", orderID),
			sql.Named("productId", item.Product),
			sql.Named("quantity", item.Quantity),
			sql.Named("price", item.Price),
		)
		if err != nil {
			return 0, err
		}
	}

	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return orderID, nil
}

// UpdateOrder changes the status. When the status becomes Complete, the
// database stamps fulfilled_at with its own UTC clock (only the first time).
func (r *SqlOrderRepo) UpdateOrder(order Order) error {
	orderID, err := strconv.Atoi(order.OrderID)
	if err != nil {
		return fmt.Errorf("invalid order id %q: %w", order.OrderID, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), sqlQueryTimeout)
	defer cancel()

	log.Printf("Updating order %d to status %d", orderID, order.Status)
	result, err := r.db.ExecContext(ctx, `
UPDATE dbo.orders
SET status = @status,
    fulfilled_at = CASE WHEN @status = @complete
                        THEN COALESCE(fulfilled_at, SYSUTCDATETIME())
                        ELSE NULL END
WHERE order_id = @orderId`,
		sql.Named("status", int(order.Status)),
		sql.Named("complete", int(Complete)),
		sql.Named("orderId", orderID),
	)
	if err != nil {
		log.Printf("Failed to update order %d: %s", orderID, err)
		return err
	}

	affected, err := result.RowsAffected()
	if err == nil && affected == 0 {
		return errors.New("order " + order.OrderID + " not found")
	}
	return nil
}

// scanOrders turns joined order/item rows into orders, keeping the query order.
func scanOrders(rows *sql.Rows) ([]Order, error) {
	var orders []Order
	index := map[int]int{} // order_id -> position in orders

	for rows.Next() {
		var (
			orderID     int
			customerID  string
			status      int
			placedAt    time.Time
			fulfilledAt sql.NullTime
			productID   sql.NullInt64
			quantity    sql.NullInt64
			price       sql.NullFloat64
		)
		if err := rows.Scan(&orderID, &customerID, &status, &placedAt, &fulfilledAt,
			&productID, &quantity, &price); err != nil {
			log.Printf("Failed to read order row: %s", err)
			return nil, err
		}

		pos, seen := index[orderID]
		if !seen {
			order := Order{
				OrderID:    strconv.Itoa(orderID),
				CustomerID: customerID,
				Items:      []Item{},
				Status:     Status(status),
				PlacedAt:   placedAt.UTC(),
			}
			if fulfilledAt.Valid {
				t := fulfilledAt.Time.UTC()
				order.FulfilledAt = &t
			}
			orders = append(orders, order)
			pos = len(orders) - 1
			index[orderID] = pos
		}

		if productID.Valid {
			orders[pos].Items = append(orders[pos].Items, Item{
				Product:  int(productID.Int64),
				Quantity: int(quantity.Int64),
				Price:    price.Float64,
			})
		}
	}

	return orders, rows.Err()
}
