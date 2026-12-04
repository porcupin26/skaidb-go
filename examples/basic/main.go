// Basic usage: go run ./examples/basic "skaidb://user:pass@host:7000/?consistency=quorum"
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"

	"github.com/porcupin26/skaidb-go"
)

func main() {
	dsn := "skaidb://localhost:7000/"
	if len(os.Args) > 1 {
		dsn = os.Args[1]
	}

	db, err := sql.Open("skaidb", dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	must(db.Exec("CREATE TABLE people (PRIMARY KEY (id))"))
	for _, p := range []struct {
		id, age int
		name    string
	}{{1, 36, "Ada"}, {2, 54, "Linus"}, {3, 80, "Margaret"}} {
		must(db.Exec("INSERT INTO people (id, name, age) VALUES (?, ?, ?)", p.id, p.name, p.age))
	}

	rows, err := db.Query("SELECT id, name, age FROM people WHERE age > ?", 40)
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, age int
		var name string
		if err := rows.Scan(&id, &name, &age); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%d  %-10s %d\n", id, name, age)
	}

	// A search that must see the write before it: on a pinned connection,
	// with the search wait on, the INSERT answers once its row is
	// searchable, so the MATCH behind it finds Grace.
	ctx := context.Background()
	must(db.Exec("CREATE SEARCH INDEX people_fts ON people (name)"))
	conn, err := db.Conn(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if err := skaidb.SetSearchWait(ctx, conn, true); err != nil { // SET SEARCH WAIT ON
		log.Fatal(err)
	}
	must(conn.ExecContext(ctx, "INSERT INTO people (id, name, age) VALUES (?, ?, ?)", 4, "Grace", 85))
	var found int
	if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM people WHERE MATCH(name, 'grace')").Scan(&found); err != nil {
		log.Fatal(err)
	}
	// One row: the insert answered once it was searchable.
	fmt.Printf("rows matching 'grace' right after the insert: %d\n", found)
	conn.Close() // the driver clears the search wait before the next borrower

	must(db.Exec("DROP TABLE people"))
}

func must(_ sql.Result, err error) {
	if err != nil {
		log.Fatal(err)
	}
}
