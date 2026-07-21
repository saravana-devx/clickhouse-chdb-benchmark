package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/chdb-io/chdb-go/chdb"
	_ "github.com/chdb-io/chdb-go/chdb/driver"
)

const csvFile   = `'data.csv'`
const csvSchema = `'id UInt64, username String, display_name String,
	email String, content_title String, content_body String,
	category String, like_count UInt32, view_count UInt32,
	comment_count UInt32, is_deleted UInt8, created_at String'`

const queryEmbedding = `[-0.06181463971734047, -0.014047587290406227, 0.014717771671712399, -0.03618995100259781, -0.037924543023109436, -0.010440419428050518, -0.009927925653755665, 0.007549428381025791, -0.0036794429179280996, 0.011373421177268028, -0.003158736042678356, -0.09671678394079208, 0.0635492354631424, 0.010433848947286606, -0.00640617311000824, -0.025348734110593796, -0.01938278041779995, 0.009474565275013447, -0.03282588720321655, -0.000835677026771009, 0.04859492927789688, 0.0003209246206097305, -0.0264525655657053, -0.07931827753782272, -0.010499552823603153, 0.08052723854780197, 0.00871239509433508, -0.030644502490758896, -0.019014835357666016, -0.16788771748542786, 0.005887108854949474, -0.004642011597752571, 0.010335292667150497, 0.02616346813738346, -0.026557693257927895, 0.019987259060144424, -0.02429746463894844, -0.030697066336870193, -0.022392038255929947, 0.04410075023770332, 0.04746481403708458, 0.029540671035647392, -0.04762250557541847, -0.031354110687971115, 0.030723348259925842, -0.0915655642747879, -0.022733701393008232, 0.009684819728136063, -0.010322151705622673, -0.007969936355948448, -0.08136825263500214, -0.017582479864358902, -0.034429073333740234, -0.06428512185811996, 0.0012968393275514245, 0.001332155428826809, 0.08967328071594238, 0.12110623717308044, -0.03004002384841442, -0.06428512185811996, 0.03032912313938141, 0.010906919836997986, -0.09608602523803711, 0.11164481192827225, 0.008548134006559849, 0.047123152762651443, 0.007562569342553616, 0.04389049857854843, -0.007286611013114452, 0.026084622368216515, -0.049173127859830856, -0.0012188154505565763, 0.00515779061242938, 0.07895033061504364, -0.022957095876336098, -0.008219612762331963, -0.054140374064445496, 0.012654655613005161, 0.05075003206729889, -0.009980488568544388, -0.022865109145641327, -0.01621583104133606, 0.02654455229640007, 0.03787197917699814, -0.022720560431480408, -0.042655255645513535, -0.12657283246517181, 0.03350921347737312, -0.008962071500718594, -0.02157730422914028, 0.004451469052582979, 0.007082927506417036, -0.0020466900896281004, 0.05025067925453186, -0.019566752016544342, 0.03831876814365387, 0.01929079368710518, 0.014060728251934052, -0.012924043461680412, 0.2981399893760681, -0.047123152762651443, -0.018725736066699028, 0.01325913518667221, 0.0017510205507278442, 0.018160678446292877, -0.035611752420663834, -0.008692683652043343, 0.01022359449416399, 0.03540149703621864, 0.004297063685953617, -0.010874067433178425, -0.03435022756457329, 0.019317075610160828, -0.04115719720721245, 0.028095174580812454, 0.012523246929049492, -0.020552316680550575, -0.06055311858654022, 0.00687924399971962, 0.030118867754936218, 0.007825386710464954, -0.06990941613912582, -0.002209308324381709, 0.02352215349674225, 0.0727478414773941, 0.037004683166742325, -0.014310404658317566, 0.08315540850162506, 0.03784569725394249, 0.07106581330299377, 0.07159144431352615, 0.06155182421207428, -0.0563480406999588, -0.008502141572535038, 0.045204583555459976, -0.007785963825881481, -0.01858118735253811, 0.0036991541273891926, 0.0042346445843577385, 0.005410752259194851, 0.008659831248223782, -0.03445535525679588, -0.015098856762051582, -0.06370692700147629, 0.0052037835121154785, 0.056295476853847504, -0.037530317902565, 0.05174873769283295, 0.007930513471364975, -0.02517790161073208, 0.0029994030483067036, 0.06675560772418976, 0.04549368470907211, -0.052064117044210434, -0.0031028874218463898, 0.06460050493478775, 0.043785370886325836, 0.028357991948723793, -0.02420547790825367, 0.00821304228156805, -0.11490374803543091, -0.027884921059012413, -0.014481236226856709, 0.03642648458480835, 0.004030961077660322, -0.09902957826852798, -0.014034446328878403, 0.016794029623270035, -0.04841095581650734, -0.013423396274447441, 0.031590644270181656, 0.038634151220321655, -0.033220112323760986, -0.039396319538354874, 0.04065784439444542, 0.019395921379327774, -0.02184012159705162, -0.03668930381536484, 0.0036268795374780893, 0.04512573778629303, -0.014494377188384533, 0.009316874668002129, -0.04864749312400818, 0.004819413181394339, 0.018633749336004257, -0.05382499471306801, -0.04494176805019379, -0.0022520162165164948, -0.0062057748436927795, 0.048043012619018555, -0.07385167479515076, -0.0029501246754080057, -0.0022224492859095335, -0.061919767409563065, 0.003321354277431965, -0.00019197986694052815, 0.013272276148200035, -0.038870684802532196, 0.00046609013224951923, 0.026767946779727936, 0.1669415831565857, 0.023206772282719612, 0.0023226484190672636, 0.05219552665948868, -0.04772762954235077, -0.047569941729307175, 0.056032657623291016, -0.02293081395328045, 0.0229045320302248, 0.039790548384189606, -0.036794427782297134, -0.025703536346554756, 0.028857344761490822, 0.03027655929327011, -0.028042610734701157, -0.02000040002167225, 0.014941166155040264, 0.040053363889455795, -0.028042610734701157, 0.03424509987235069, -0.03130154684185982, -0.052510906010866165, -0.06407486647367477, -0.27837613224983215, -0.011136884801089764, 0.005538875702768564, 0.02597949467599392, -0.020368345081806183, -0.07227477431297302, 0.04178795963525772, -0.012976606376469135, -0.015466800890862942, 0.03802967071533203, 0.094088613986969, -0.0564006045460701, 0.013180290348827839, -0.0041590845212340355, -0.027201596647500992, 0.02394266054034233, -0.033929720520973206, 0.0170174241065979, -0.03269447758793831, 0.06149926036596298, -0.00033776136115193367, -0.007345744874328375, 0.018305229023098946, -0.09330015629529953, -0.03004002384841442, -0.0013264063745737076, 0.1504366546869278, -0.01952732913196087, 0.07500807195901871, -0.0199741180986166, 0.03618995100259781, -0.0234958715736866, -0.017805876210331917, -0.07826700806617737, 0.019724441692233086, 0.003856844734400511, 0.06092106178402901, 0.03944888338446617, 0.05960697680711746, 0.025729818269610405, 0.02337760291993618, 0.023272477090358734, 0.029304133728146553, -0.028095174580812454, -0.0012968393275514245, -0.012759782373905182, -0.04212962090969086, -0.0705927386879921, -0.052537187933921814, 0.018686313182115555, 0.03834505006670952, 0.07574395835399628, 0.06959403306245804, 0.03379831090569496, -0.029908614233136177, -0.06628253310918808, 0.009448283351957798, -0.02080199308693409, -0.007877949625253677, 0.006504729390144348, 0.004369338508695364, -0.00025480962358415127, -0.017976706847548485, -0.060763370245695114, 0.028016328811645508, -0.010998906567692757, 0.014257840812206268, -0.053930118680000305, 0.024625984951853752, 0.015177701599895954, 0.0021436039824038744, 0.033272676169872284, -0.01888342574238777, 0.04299691691994667, -0.007470583077520132, 0.08194644749164581, -0.02328561805188656, -0.057872381061315536, 0.004021105356514454, -0.044784076511859894, 0.02477053552865982, -0.014836039394140244, -0.019330216571688652, -0.01829208806157112, 0.0633389800786972, 0.04612444341182709, 0.015585068613290787, -0.01021045446395874, 0.0398956723511219, 0.013916178606450558, -0.005496168043464422, 0.03687327355146408, 0.018738877028226852, -0.021656149998307228, 0.021353909745812416, -0.023456448689103127, -0.31096547842025757, 0.028988754376769066, -0.024034647271037102, 0.05923902988433838, 0.00828531663864851, 0.04410075023770332, 0.07495550811290741, -0.06896327435970306, -0.07600677758455276, 0.033719465136528015, 0.021643009036779404, -0.0025838231667876244, 0.03787197917699814, -0.03684699162840843, -0.02406092919409275, 0.03358805924654007, 0.061656951904296875, -0.0176350437104702, -0.005880538374185562, -0.04557252675294876, 0.05713649094104767, 0.05655829235911369, 0.20499753952026367, -0.058345451951026917, 0.036794427782297134, 0.059133902192115784, -0.010768940672278404, 0.017674466595053673, 0.1314086765050888, 0.0539826825261116, 0.009967347607016563, 0.041971929371356964, 0.08715023100376129, -0.040027081966400146, 0.01772703044116497, 0.03569059446454048, -0.024008365347981453, 0.013653361238539219, -0.012963465414941311, -0.015992436558008194, -0.013232853263616562, -0.012181583791971207, 0.00687924399971962, 0.04633469879627228, 0.05524420738220215, -0.037477754056453705, -0.0423135943710804, -0.0894104614853859, -0.014441813342273235, 0.015401097014546394, -0.06975172460079193, -0.027595821768045425, -0.027175314724445343, -0.020499752834439278, -0.04063156247138977, 0.041498858481645584, -0.019540470093488693, -0.0014865606790408492, -0.05566471442580223, -0.011222301051020622, 0.029566951096057892, -0.0775836855173111, 0.08725535869598389, 0.007082927506417036, 0.022615432739257812]`


// ── helpers ───────────────────────────────────────────────────────────────────

func measure(label string, fn func() (int, error)) {
	start := time.Now()
	count, err := fn()
	elapsed := time.Since(start)
	if err != nil {
		fmt.Printf("  %-48s ERROR: %v\n", label, err)
		return
	}
	fmt.Printf("  %-48s %7.2f ms   rows: %d\n", label, float64(elapsed.Milliseconds()), count)
}

func sep() { fmt.Println("  " + strings.Repeat("─", 72)) }

func countSQL(rows *sql.Rows) (int, error) {
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
	}
	return n, rows.Err()
}

// ── Benchmark 1: ClickHouse Docker (ngramDistance) ───────────────────────────

func benchClickHouse() {
	fmt.Println("\n┌─ [1] ClickHouse Server — ngramDistance (1M rows, MergeTree) ──────────┐")
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:            []string{"localhost:9100"},
		Auth:            clickhouse.Auth{Database: "benchmark", Username: "default", Password: "benchmark123"},
		DialTimeout:     5 * time.Second,
		MaxOpenConns:    10,
		MaxIdleConns:    5,
		ConnMaxLifetime: time.Hour,
	})
	if err != nil {
		log.Fatal("clickhouse open:", err)
	}
	defer conn.Close()
	ctx := context.Background()

	run := func(label, q string) {
		measure(label, func() (int, error) {
			rows, err := conn.Query(ctx, q)
			if err != nil {
				return 0, err
			}
			defer rows.Close()
			n := 0
			for rows.Next() {
				n++
			}
			return n, rows.Err()
		})
	}

	run("Q1  exact username",
		`SELECT id, username FROM benchmark.content WHERE username = 'johnsmith' AND is_deleted = 0`)
	run("Q2  fuzzy username (ngramDistance)",
		`SELECT id, username, ngramDistance(username,'johnsmitth') AS s FROM benchmark.content WHERE is_deleted = 0 AND ngramDistance(username,'johnsmitth') < 0.4 ORDER BY s ASC LIMIT 20`)
	run("Q3  content ILIKE title",
		`SELECT id, content_title, like_count FROM benchmark.content WHERE content_title ILIKE '%golang%' AND is_deleted = 0 ORDER BY like_count DESC LIMIT 20`)
	run("Q4  fuzzy content (ngramDistance)",
		`SELECT id, content_title, ngramDistance(content_title,'golng tutorial') AS s FROM benchmark.content WHERE is_deleted = 0 AND ngramDistance(content_title,'golng tutorial') < 0.5 ORDER BY s ASC LIMIT 20`)
	run("Q5  multi-field search",
		`SELECT id, content_title FROM benchmark.content WHERE (content_title ILIKE '%docker%' OR content_body ILIKE '%docker%') AND is_deleted = 0 LIMIT 20`)
	run("Q6  category + popularity sort",
		`SELECT id, content_title, like_count FROM benchmark.content WHERE category = 'technology' AND is_deleted = 0 ORDER BY like_count DESC LIMIT 20`)
	run("Q7  date range filter",
		`SELECT id, content_title FROM benchmark.content WHERE category = 'technology' AND is_deleted = 0 AND created_at >= '2024-01-01 00:00:00' LIMIT 20`)

	fmt.Println("└────────────────────────────────────────────────────────────────────────┘")
}

// ── Benchmark 2: chDB stateless CSV (ngramDistance) ──────────────────────────

func benchChDBNgram() {
	fmt.Println("\n┌─ [2] chDB Stateless — ngramDistance (1M rows, raw CSV) ───────────────┐")
	db, err := sql.Open("chdb", "")
	if err != nil {
		log.Fatal("chdb open:", err)
	}
	defer db.Close()

	from := fmt.Sprintf("file(%s, CSVWithNames, %s)", csvFile, csvSchema)

	run := func(label, q string) {
		measure(label, func() (int, error) {
			rows, err := db.Query(q)
			if err != nil {
				return 0, err
			}
			return countSQL(rows)
		})
	}

	run("Q1  exact username",
		fmt.Sprintf(`SELECT id, username FROM %s WHERE username = 'johnsmith' AND is_deleted = 0`, from))
	run("Q2  fuzzy username (ngramDistance)",
		fmt.Sprintf(`SELECT id, username, toFloat64(ngramDistance(username,'johnsmitth')) AS s FROM %s WHERE is_deleted = 0 AND toFloat64(ngramDistance(username,'johnsmitth')) < 0.4 ORDER BY s ASC LIMIT 20`, from))
	run("Q3  content ILIKE title",
		fmt.Sprintf(`SELECT id, content_title, like_count FROM %s WHERE content_title ILIKE '%%golang%%' AND is_deleted = 0 ORDER BY like_count DESC LIMIT 20`, from))
	run("Q4  fuzzy content (ngramDistance)",
		fmt.Sprintf(`SELECT id, content_title, toFloat64(ngramDistance(content_title,'golng tutorial')) AS s FROM %s WHERE is_deleted = 0 AND toFloat64(ngramDistance(content_title,'golng tutorial')) < 0.5 ORDER BY s ASC LIMIT 20`, from))
	run("Q5  multi-field search",
		fmt.Sprintf(`SELECT id, content_title FROM %s WHERE (content_title ILIKE '%%docker%%' OR content_body ILIKE '%%docker%%') AND is_deleted = 0 LIMIT 20`, from))
	run("Q6  category + popularity sort",
		fmt.Sprintf(`SELECT id, content_title, like_count FROM %s WHERE category = 'technology' AND is_deleted = 0 ORDER BY like_count DESC LIMIT 20`, from))
	run("Q7  date range filter",
		fmt.Sprintf(`SELECT id, content_title FROM %s WHERE category = 'technology' AND is_deleted = 0 AND created_at >= '2024-01-01 00:00:00' LIMIT 20`, from))

	fmt.Println("└────────────────────────────────────────────────────────────────────────┘")
}

// ── Benchmark 3: chDB session MergeTree (ngramDistance) ──────────────────────

const createContentTable = `CREATE TABLE IF NOT EXISTS search.content (
	id            UInt64,
	username      String,
	display_name  String,
	email         String,
	content_title String,
	content_body  String,
	category      String,
	like_count    UInt32,
	view_count    UInt32,
	comment_count UInt32,
	is_deleted    UInt8,
	created_at    String
) ENGINE = MergeTree() ORDER BY id`

const insertContent = `INSERT INTO search.content
	(id, username, display_name, email, content_title, content_body,
	 category, like_count, view_count, comment_count, is_deleted, created_at)
	SELECT id, username, display_name, email, content_title, content_body,
	       category, like_count, view_count, comment_count, is_deleted, created_at
	FROM file(%s, CSVWithNames, %s)`

func setupChDBSessionNgram(session *chdb.Session) error {
	if _, err := session.Query(`CREATE DATABASE IF NOT EXISTS search`, "CSV"); err != nil {
		return fmt.Errorf("create db: %w", err)
	}
	if _, err := session.Query(createContentTable, "CSV"); err != nil {
		return fmt.Errorf("create table: %w", err)
	}

	res, err := session.Query(`SELECT count() FROM search.content`, "CSV")
	if err != nil {
		return fmt.Errorf("count: %w", err)
	}
	if strings.TrimSpace(string(res.Buf())) != "0" {
		// Validate that like_count actually holds numeric data
		probe, probeErr := session.Query(`SELECT max(like_count) FROM search.content`, "CSV")
		if probeErr == nil && strings.TrimSpace(string(probe.Buf())) != "" {
			return nil
		}
		fmt.Println("  [setup] detected corrupted data, rebuilding table...")
		session.Query(`DROP TABLE IF EXISTS search.content`, "CSV")
		session.Query(createContentTable, "CSV")
	}

	fmt.Println("  [setup] loading 1M rows into chDB MergeTree (first run, may take ~30s)...")
	_, err = session.Query(fmt.Sprintf(insertContent, csvFile, csvSchema), "CSV")
	return err
}

func benchChDBSession() {
	fmt.Println("\n┌─ [3] chDB Session — ngramDistance (1M rows, MergeTree) ───────────────┐")

	session, err := chdb.NewSession("./chdb_data_ngram")
	if err != nil {
		log.Fatal("chdb session open:", err)
	}
	if err := setupChDBSessionNgram(session); err != nil {
		log.Fatalf("session [3] setup: %v", err)
	}

	run := func(label, q string) {
		measure(label, func() (int, error) {
			result, err := session.Query(q, "CSV")
			if err != nil {
				return 0, err
			}
			lines := strings.Split(strings.TrimSpace(string(result.Buf())), "\n")
			if len(lines) == 1 && lines[0] == "" {
				return 0, nil
			}
			return len(lines), nil
		})
	}

	run("Q1  exact username",
		`SELECT id, username FROM search.content WHERE username = 'johnsmith' AND is_deleted = 0`)
	run("Q2  fuzzy username (ngramDistance)",
		`SELECT id, username, ngramDistance(username,'johnsmitth') AS s FROM search.content WHERE is_deleted = 0 AND ngramDistance(username,'johnsmitth') < 0.4 ORDER BY s ASC LIMIT 20`)
	run("Q3  content ILIKE title",
		`SELECT id, content_title, like_count FROM search.content WHERE content_title ILIKE '%golang%' AND is_deleted = 0 ORDER BY like_count DESC LIMIT 20`)
	run("Q4  fuzzy content (ngramDistance)",
		`SELECT id, content_title, ngramDistance(content_title,'golng tutorial') AS s FROM search.content WHERE is_deleted = 0 AND ngramDistance(content_title,'golng tutorial') < 0.5 ORDER BY s ASC LIMIT 20`)
	run("Q5  multi-field search",
		`SELECT id, content_title FROM search.content WHERE (content_title ILIKE '%docker%%' OR content_body ILIKE '%docker%') AND is_deleted = 0 LIMIT 20`)
	run("Q6  category + popularity sort",
		`SELECT id, content_title, like_count FROM search.content WHERE category = 'technology' AND is_deleted = 0 ORDER BY like_count DESC LIMIT 20`)
	run("Q7  date range filter",
		`SELECT id, content_title FROM search.content WHERE category = 'technology' AND is_deleted = 0 AND created_at >= '2024-01-01 00:00:00' LIMIT 20`)

	fmt.Println("└────────────────────────────────────────────────────────────────────────┘")
}

// ── Benchmark 4: chDB session (cosineDistance embeddings) ────────────────────

func setupChDBSessionEmb(session *chdb.Session) error {
	ddl := []string{
		`CREATE DATABASE IF NOT EXISTS search`,
		`CREATE TABLE IF NOT EXISTS search.content_vectors (
			id            UInt64,
			content_title String,
			category      LowCardinality(String),
			like_count    UInt32,
			is_deleted    UInt8,
			created_at    String,
			embedding     Array(Float32)
		) ENGINE = MergeTree() ORDER BY id`,
	}
	for _, s := range ddl {
		if _, err := session.Query(s, "CSV"); err != nil {
			return fmt.Errorf("DDL: %w", err)
		}
	}
	res, err := session.Query(`SELECT count() FROM search.content_vectors`, "CSV")
	if err != nil {
		return fmt.Errorf("count: %w", err)
	}
	if strings.TrimSpace(string(res.Buf())) != "0" {
		return nil
	}
	dims := strings.Count(queryEmbedding, ",") + 1
	fmt.Printf("  [setup] generating 100K rows with %d-dim embeddings (first run)...\n", dims)
	_, err = session.Query(fmt.Sprintf(`
		INSERT INTO search.content_vectors
		SELECT
			number AS id,
			concat('Content title ', toString(number)) AS content_title,
			['technology','science','sports','entertainment','business'][(rand() %% 5) + 1] AS category,
			rand() %% 10000 AS like_count,
			0 AS is_deleted,
			if(number %% 2 = 0, '2023-06-01 00:00:00', '2024-06-01 00:00:00') AS created_at,
			arrayMap(x -> toFloat32(rand()) / 4294967295.0 - 0.5, range(%d)) AS embedding
		FROM numbers(100000)`, dims), "CSV")
	return err
}

func benchChDBEmbedding() {
	fmt.Println("\n┌─ [4] chDB Session — cosineDistance (100K rows, embeddings) ───────────┐")

	session, err := chdb.NewSession("./chdb_data")
	if err != nil {
		log.Fatal("chdb embedding session open:", err)
	}
	if err := setupChDBSessionEmb(session); err != nil {
		log.Fatalf("session [4] setup: %v", err)
	}

	emb := strings.ReplaceAll(strings.ReplaceAll(queryEmbedding, "\n", ""), "\t", "")

	run := func(label, q string) {
		measure(label, func() (int, error) {
			result, err := session.Query(q, "CSV")
			if err != nil {
				return 0, err
			}
			lines := strings.Split(strings.TrimSpace(string(result.Buf())), "\n")
			if len(lines) == 1 && lines[0] == "" {
				return 0, nil
			}
			return len(lines), nil
		})
	}

	run("Q1  pure vector search top 20",
		fmt.Sprintf(`SELECT id, content_title, cosineDistance(embedding, %s) AS score FROM search.content_vectors WHERE is_deleted = 0 ORDER BY score ASC LIMIT 20`, emb))
	run("Q2  vector + category filter",
		fmt.Sprintf(`SELECT id, content_title, cosineDistance(embedding, %s) AS score FROM search.content_vectors WHERE is_deleted = 0 AND category = 'technology' ORDER BY score ASC LIMIT 20`, emb))
	run("Q3  vector + popularity boost",
		fmt.Sprintf(`SELECT id, content_title, cosineDistance(embedding, %s) - (like_count / 100000.0) AS final_score FROM search.content_vectors WHERE is_deleted = 0 ORDER BY final_score ASC LIMIT 20`, emb))
	run("Q4  vector + date range",
		fmt.Sprintf(`SELECT id, content_title, cosineDistance(embedding, %s) AS score FROM search.content_vectors WHERE is_deleted = 0 AND created_at >= '2024-01-01 00:00:00' ORDER BY score ASC LIMIT 20`, emb))
	run("Q5  count similar (score < 0.5)",
		fmt.Sprintf(`SELECT count() FROM search.content_vectors WHERE is_deleted = 0 AND cosineDistance(embedding, %s) < 0.5`, emb))

	fmt.Println("└────────────────────────────────────────────────────────────────────────┘")
}

// ── main ─────────────────────────────────────────────────────────────────────

func main() {
	fmt.Println("╔════════════════════════════════════════════════════════════════════════╗")
	fmt.Println("║         Cosmos Search Benchmark — 4-way comparison                    ║")
	fmt.Println("║  [1] ClickHouse Server  ngramDistance   1M rows  MergeTree            ║")
	fmt.Println("║  [2] chDB Stateless     ngramDistance   1M rows  raw CSV              ║")
	fmt.Println("║  [3] chDB Session       ngramDistance   1M rows  MergeTree            ║")
	fmt.Println("║  [4] chDB Session       cosineDistance  100K     embeddings           ║")
	fmt.Println("╚════════════════════════════════════════════════════════════════════════╝")
	fmt.Printf("\n  %-48s %10s   %s\n", "Query", "Time (ms)", "Rows")
	sep()

	benchClickHouse()
	benchChDBNgram()
	benchChDBSession()
	benchChDBEmbedding()

	sep()
	fmt.Println("  Notes:")
	fmt.Println("    [1] ClickHouse server — concurrent users, production ready")
	fmt.Println("    [2] chDB CSV — no index, full scan every query")
	fmt.Println("    [3] chDB MergeTree — same engine as [1], single process")
	fmt.Println("    [4] chDB embeddings — semantic search, different result type")
	fmt.Println("    [1] vs [3] shows true chDB vs ClickHouse server difference")
	sep()
}