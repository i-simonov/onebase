package ui

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/ivantit66/onebase/internal/auth"
	"github.com/ivantit66/onebase/internal/dbtest"
	"github.com/ivantit66/onebase/internal/dsl/ast"
	"github.com/ivantit66/onebase/internal/dsl/interpreter"
	"github.com/ivantit66/onebase/internal/metadata"
	"github.com/ivantit66/onebase/internal/runtime"
	"github.com/ivantit66/onebase/internal/storage"
)

// Событие модуля объекта «ПослеЗаписи» проверяется через те же двери, которыми
// пользуются люди и код: маршруты сервера и обработка на DSL. Обработчик пишет в
// справочник-журнал строку с тем, что он увидел запросом и что лежит в
// ЭтотОбъект, — по строке на вызов. Одна строка с окончательными значениями и
// есть контракт события: один вызов на операцию, после всех записей.

const afterWriteDocEvents = `
Процедура ПриЗаписи()
 ЭтотОбъект.Расчет = Строка(ЭтотОбъект.Ввод) + "+W";
 ЭтотОбъект.Передано = "записью";
КонецПроцедуры

Процедура ОбработкаПроведения()
 Для Каждого Стр Из ЭтотОбъект.Товары Цикл
  Дв = Движения.ОстаткиТеста.Добавить();
  Дв.ВидДвижения = "Приход";
  Дв.Товар = Стр.Товар;
  Дв.Количество = Стр.Количество;
 КонецЦикла;
 ЭтотОбъект.Передано = "проведением";
КонецПроцедуры

Процедура ОбработкаУдаленияПроведения()
 ЭтотОбъект.Передано = "отменой";
КонецПроцедуры
`

const afterWriteDocHandler = `
Процедура ПослеЗаписи()
 Зап = Новый Запрос;
 Зап.Текст = "ВЫБРАТЬ Д.Расчет КАК Расчет, Д.Проведен КАК Проведен, Д.ПометкаУдаления КАК Пометка ИЗ Документ.Заказ КАК Д ГДЕ Д.Ссылка = &Ссылка";
 Зап.УстановитьПараметр("Ссылка", ЭтотОбъект.Ссылка);
 Стр = Зап.Выполнить()[0];
 Зап.Текст = "ВЫБРАТЬ Т.Товар КАК Товар ИЗ Заказ_Товары КАК Т ГДЕ Т.parent_id = &Ссылка";
 СтрокВБазе = Зап.Выполнить().Количество();
 Зап.Текст = "ВЫБРАТЬ Р.Товар КАК Товар ИЗ РегистрНакопления.ОстаткиТеста КАК Р ГДЕ Р.recorder = &Ссылка";
 Движений = Зап.Выполнить().Количество();

 Зап = Справочники.ЖурналТеста.Создать();
 Зап.Наименование = "база " + Стр.Расчет + "/" + ?(Стр.Проведен, "проведен", "черновик") + "/" + ?(Стр.Пометка, "помечен", "живой")
  + "/строк " + СтрокВБазе + "/движений " + Движений;
 Зап.Объект = "объект " + ЭтотОбъект.Расчет + "/" + ?(ЭтотОбъект.Проведен, "проведен", "черновик") + "/" + ?(ЭтотОбъект.ПометкаУдаления, "помечен", "живой")
  + "/строк " + ЭтотОбъект.Товары.Количество() + "/передано " + ?(ЭтотОбъект.Передано = Неопределено, "ничем", ЭтотОбъект.Передано);
 Зап.Записать();
 Сообщить("после записи");
%s
КонецПроцедуры
`

const afterWriteCatalogModule = `
Процедура ПриЗаписи()
 ЭтотОбъект.Артикул = Строка(ЭтотОбъект.Артикул) + "+W";
КонецПроцедуры

Процедура ПослеЗаписи()
 Зап = Новый Запрос;
 Зап.Текст = "ВЫБРАТЬ Т.Наименование КАК Наименование, Т.Артикул КАК Артикул, Т.ПометкаУдаления КАК Пометка ИЗ Справочник.Товар КАК Т ГДЕ Т.Ссылка = &Ссылка";
 Зап.УстановитьПараметр("Ссылка", ЭтотОбъект.Ссылка);
 Стр = Зап.Выполнить()[0];
 Зап = Справочники.ЖурналТеста.Создать();
 Зап.Наименование = "база " + Стр.Наименование + "/" + Стр.Артикул + "/" + ?(Стр.Пометка, "помечен", "живой");
 Зап.Объект = "объект " + ЭтотОбъект.Наименование + "/" + ЭтотОбъект.Артикул + "/" + ?(ЭтотОбъект.ПометкаУдаления, "помечен", "живой");
 Зап.Записать();
%s
КонецПроцедуры
`

func afterWriteServer(t *testing.T, db *storage.DB, docModule, catalogModule string) (*Server, *metadata.Entity, *metadata.Entity) {
	t.Helper()
	doc := &metadata.Entity{Name: "Заказ", Kind: metadata.KindDocument, Posting: true,
		Fields: []metadata.Field{
			{Name: "Номер", Type: metadata.FieldTypeString},
			{Name: "Ввод", Type: metadata.FieldTypeString},
			{Name: "Расчет", Type: metadata.FieldTypeString},
		},
		TableParts: []metadata.TablePart{{Name: "Товары", Fields: []metadata.Field{
			{Name: "Товар", Type: metadata.FieldTypeString},
			{Name: "Количество", Type: metadata.FieldTypeNumber},
		}}},
	}
	goods := &metadata.Entity{Name: "Товар", Kind: metadata.KindCatalog, Hierarchical: true,
		Fields: []metadata.Field{
			{Name: "Наименование", Type: metadata.FieldTypeString},
			{Name: "Артикул", Type: metadata.FieldTypeString},
		},
	}
	journal := &metadata.Entity{Name: "ЖурналТеста", Kind: metadata.KindCatalog, Fields: []metadata.Field{
		{Name: "Наименование", Type: metadata.FieldTypeString},
		{Name: "Объект", Type: metadata.FieldTypeString},
	}}
	stock := &metadata.Register{Name: "ОстаткиТеста",
		Dimensions: []metadata.Field{{Name: "Товар", Type: metadata.FieldTypeString}},
		Resources:  []metadata.Field{{Name: "Количество", Type: metadata.FieldTypeNumber}},
	}
	entities := []*metadata.Entity{doc, goods, journal}
	ctx := context.Background()
	if err := db.Migrate(ctx, entities); err != nil {
		t.Fatal(err)
	}
	if err := db.MigrateRegisters(ctx, []*metadata.Register{stock}); err != nil {
		t.Fatal(err)
	}
	programs := map[string]*ast.Program{}
	if docModule != "" {
		programs[doc.Name] = mustParse(t, docModule)
	}
	if catalogModule != "" {
		programs[goods.Name] = mustParse(t, catalogModule)
	}
	registry := runtime.NewRegistry()
	registry.Load(runtime.LoadOptions{Entities: entities, Registers: []*metadata.Register{stock}, Programs: programs})
	interp := interpreter.New()
	interp.LookupProc = registry.GetModuleProc
	s := New(registry, db, interp, nil, Config{}, nil)
	t.Cleanup(s.Close)
	return s, doc, goods
}

// afterWriteJournal возвращает строки журнала как «<база> | <объект>».
func afterWriteJournal(t *testing.T, s *Server) []string {
	t.Helper()
	journal := s.reg.GetEntity("ЖурналТеста")
	rows, err := s.store.List(context.Background(), journal.Name, journal, storage.ListParams{})
	if err != nil {
		t.Fatal(err)
	}
	lines := make([]string, 0, len(rows))
	for _, row := range rows {
		lines = append(lines, fmt.Sprintf("%v | %v", row["Наименование"], row["Объект"]))
	}
	return lines
}

func postUI(t *testing.T, s *Server, user *auth.User, path string, form url.Values) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if user != nil {
		req = req.WithContext(auth.ContextWithUser(req.Context(), user))
	}
	r := chi.NewRouter()
	s.Mount(r)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

// afterWriteDoor — один путь записи. open выполняет операцию от имени user и
// возвращает текст отказа, который увидит пользователь; пусто — записано.
type afterWriteDoor struct {
	name string
	seed string
	open func(t *testing.T, s *Server, user *auth.User, id uuid.UUID) string
	want string
}

const (
	seedNone   = "нет"
	seedDraft  = "черновик"
	seedPosted = "проведён"
	seedMarked = "помечен"
)

var afterWriteErrorBlock = regexp.MustCompile(`(?s)<div class="error">.*?</div>`)

func uiDoor(path string, form url.Values) func(*testing.T, *Server, *auth.User, uuid.UUID) string {
	return func(t *testing.T, s *Server, user *auth.User, id uuid.UUID) string {
		t.Helper()
		w := postUI(t, s, user, strings.ReplaceAll(path, "{id}", id.String()), form)
		if w.Code != http.StatusSeeOther {
			if w.Code >= http.StatusInternalServerError {
				t.Errorf("HTTP %d: отказ обработчика — не сбой сервера", w.Code)
			}
			body := w.Body.String()
			if shown := afterWriteErrorBlock.FindString(body); shown != "" {
				body = shown // форма возвращается целиком, отказ — в этом блоке
			}
			return fmt.Sprintf("HTTP %d: %s", w.Code, body)
		}
		location, err := url.Parse(w.Header().Get("Location"))
		if err != nil {
			t.Fatal(err)
		}
		return location.Query().Get("posting_error")
	}
}

func dslDoor(body string) func(*testing.T, *Server, *auth.User, uuid.UUID) string {
	return func(t *testing.T, s *Server, user *auth.User, id uuid.UUID) string {
		t.Helper()
		ctx := context.Background()
		if user != nil {
			ctx = auth.ContextWithUser(ctx, user)
		}
		source := "Процедура Выполнить()\n" + strings.ReplaceAll(body, "{id}", id.String()) + "\nКонецПроцедуры"
		if _, err := runWritePostProcessor(t, s, ctx, source); err != nil {
			return err.Error()
		}
		return ""
	}
}

func afterWriteDocumentDoors() []afterWriteDoor {
	form := func(action string) url.Values {
		return url.Values{"_action": {action}, "_version": {"1"}, "Номер": {"0001"}, "Ввод": {"стало"},
			"tp_json.Товары": {`[{"Товар":"чай","Количество":"3"},{"Товар":"кофе","Количество":"1"}]`}}
	}
	const (
		newDoc = `Д = Документы.Заказ.Создать(); Д.Номер = "0001"; Д.Ввод = "код";
 Стр = Д.Товары.Добавить(); Стр.Товар = "чай"; Стр.Количество = 1; `
		loaded = `Д = Документы.Заказ.НайтиПоНомеру("0001").ПолучитьОбъект(); Д.Ввод = "код"; `
		ref    = `(Документы.Заказ.НайтиПоНомеру("0001"));`
		path   = "/ui/document/Заказ/"
	)
	// passed — обработчик, отработавший в этой операции последним: значение,
	// которого нет в метаданных, «ПослеЗаписи» получает от него.
	line := func(calc, posted, marked string, rows, movements int, passed string) string {
		return fmt.Sprintf("база %[1]s/%[2]s/%[3]s/строк %[4]d/движений %[5]d | объект %[1]s/%[2]s/%[3]s/строк %[4]d/передано %[6]s", calc, posted, marked, rows, movements, passed)
	}
	return []afterWriteDoor{
		{"форма: записать новый", seedNone, uiDoor(path+"new", form("")), line("стало+W", "черновик", "живой", 2, 0, "записью")},
		{"форма: провести новый", seedNone, uiDoor(path+"new", form("post")), line("стало+W", "проведен", "живой", 2, 2, "проведением")},
		{"форма: записать существующий", seedDraft, uiDoor(path+"{id}", form("")), line("стало+W", "черновик", "живой", 2, 0, "записью")},
		{"форма: провести существующий", seedDraft, uiDoor(path+"{id}", form("post")), line("стало+W", "проведен", "живой", 2, 2, "проведением")},
		// Запись проведённого документа — это и отмена проведения: событие одно.
		{"форма: записать проведённый", seedPosted, uiDoor(path+"{id}", form("")), line("стало+W", "черновик", "живой", 2, 0, "отменой")},
		{"список: провести", seedDraft, uiDoor(path+"{id}/post", nil), line("было+W", "проведен", "живой", 1, 1, "проведением")},
		{"список: отменить проведение", seedPosted, uiDoor(path+"{id}/unpost", nil), line("было+W", "черновик", "живой", 1, 0, "отменой")},
		// Пометка снимает проведение, но операция остаётся одной.
		{"список: пометить проведённый", seedPosted, uiDoor(path+"{id}/delete?mark=1", nil), line("было+W", "черновик", "помечен", 1, 0, "отменой")},
		{"список: снять пометку", seedMarked, uiDoor(path+"{id}/delete?mark=0", nil), line("было+W", "черновик", "живой", 1, 0, "ничем")},
		{"код: записать новый", seedNone, dslDoor(newDoc + "Д.Записать();"), line("код+W", "черновик", "живой", 1, 0, "записью")},
		{"код: провести новый", seedNone, dslDoor(newDoc + "Д.Провести();"), line("код+W", "проведен", "живой", 1, 1, "проведением")},
		{"код: записать существующий", seedDraft, dslDoor(loaded + "Д.Записать();"), line("код+W", "черновик", "живой", 1, 0, "записью")},
		// Запись проведённого из кода проведение не снимает.
		{"код: записать проведённый", seedPosted, dslDoor(loaded + "Д.Записать();"), line("код+W", "проведен", "живой", 1, 1, "записью")},
		{"код: провести существующий", seedDraft, dslDoor(loaded + "Д.Провести();"), line("код+W", "проведен", "живой", 1, 1, "проведением")},
		{"код: провести по ссылке", seedDraft, dslDoor("Документы.Заказ.Провести" + ref), line("было+W", "проведен", "живой", 1, 1, "проведением")},
		{"код: отменить проведение", seedPosted, dslDoor("Документы.Заказ.ОтменитьПроведение" + ref), line("было+W", "черновик", "живой", 1, 0, "отменой")},
		{"код: пометить проведённый", seedPosted, dslDoor("Документы.Заказ.ПометитьНаУдаление" + ref), line("было+W", "черновик", "помечен", 1, 0, "отменой")},
		{"код: снять пометку", seedMarked, dslDoor("Документы.Заказ.СнятьПометку" + ref), line("было+W", "черновик", "живой", 1, 0, "ничем")},
	}
}

func afterWriteCatalogDoors() []afterWriteDoor {
	const (
		path   = "/ui/catalog/Товар/"
		loaded = `Т = Справочники.Товар.НайтиПоНаименованию("чай").ПолучитьОбъект(); Т.Артикул = "код"; Т.Записать();`
		ref    = `(Справочники.Товар.НайтиПоНаименованию("чай"));`
	)
	form := url.Values{"_version": {"1"}, "Наименование": {"чай"}, "Артикул": {"стало"}}
	line := func(article, marked string) string {
		return fmt.Sprintf("база чай/%[1]s/%[2]s | объект чай/%[1]s/%[2]s", article, marked)
	}
	return []afterWriteDoor{
		{"форма: записать новый", seedNone, uiDoor(path+"new", form), line("стало+W", "живой")},
		{"форма: записать существующий", seedDraft, uiDoor(path+"{id}", form), line("стало+W", "живой")},
		{"список: пометить", seedDraft, uiDoor(path+"{id}/delete?mark=1", nil), line("было+W", "помечен")},
		{"список: снять пометку", seedMarked, uiDoor(path+"{id}/delete?mark=0", nil), line("было+W", "живой")},
		{"код: записать новый", seedNone, dslDoor(`Т = Справочники.Товар.Создать(); Т.Наименование = "чай"; Т.Артикул = "код"; Т.Записать();`), line("код+W", "живой")},
		{"код: записать существующий", seedDraft, dslDoor(loaded), line("код+W", "живой")},
		{"код: пометить", seedDraft, dslDoor("Справочники.Товар.ПометитьНаУдаление" + ref), line("было+W", "помечен")},
		{"код: снять пометку", seedMarked, dslDoor("Справочники.Товар.СнятьПометку" + ref), line("было+W", "живой")},
	}
}

// seedAfterWrite кладёт исходное состояние мимо обработчиков: дверь под
// проверкой должна оставить в журнале ровно свою строку.
func seedAfterWrite(t *testing.T, s *Server, entity *metadata.Entity, seed string) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	for _, table := range []string{"заказ", "заказ_товары", "товар", "журналтеста", "рег_остаткитеста"} {
		if _, err := s.store.Exec(ctx, "DELETE FROM "+table); err != nil {
			t.Fatal(err)
		}
	}
	if seed == seedNone {
		return uuid.Nil
	}
	id := uuid.New()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	if entity.Kind == metadata.KindCatalog {
		must(s.store.Upsert(ctx, entity.Name, id, map[string]any{"Наименование": "чай", "Артикул": "было+W"}, entity))
	} else {
		must(s.store.Upsert(ctx, entity.Name, id, map[string]any{"Номер": "0001", "Ввод": "было", "Расчет": "было+W"}, entity))
		must(s.store.UpsertTablePartRows(ctx, entity.Name, "Товары", id, []map[string]any{{"Товар": "чай", "Количество": 2}}, entity.TableParts[0]))
	}
	switch seed {
	case seedPosted:
		must(s.store.WriteMovements(ctx, "ОстаткиТеста", entity.Name, id,
			[]map[string]any{{"ВидДвижения": "Приход", "Товар": "чай", "Количество": 2}}, s.reg.GetRegister("ОстаткиТеста"), nil))
		must(s.store.SetPosted(ctx, entity.Name, id, true))
	case seedMarked:
		must(s.store.MarkForDeletion(ctx, entity.Name, id, true))
	}
	return id
}

// afterWriteState — всё состояние, которое могла изменить операция.
func afterWriteState(t *testing.T, s *Server, entity *metadata.Entity) string {
	t.Helper()
	ctx := context.Background()
	rows, err := s.store.List(ctx, entity.Name, entity, storage.ListParams{})
	if err != nil {
		t.Fatal(err)
	}
	var state strings.Builder
	for _, row := range rows {
		id := uuid.MustParse(fmt.Sprint(row["id"]))
		stored, err := s.store.GetByID(ctx, entity.Name, id, entity)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&state, stored)
		for _, tp := range entity.TableParts {
			lines, err := s.store.GetTablePartRows(ctx, entity.Name, tp.Name, id, tp)
			if err != nil {
				t.Fatal(err)
			}
			fmt.Fprintln(&state, tp.Name, lines)
		}
	}
	var movements int
	if err := s.store.QueryRow(ctx, "SELECT COUNT(*) FROM рег_остаткитеста").Scan(&movements); err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(&state, "движений", movements, "журнал", afterWriteJournal(t, s))
	return state.String()
}

type afterWriteCase struct {
	title  string
	module func(tail string) (docModule, catalogModule string)
	doors  []afterWriteDoor
	entity func(doc, goods *metadata.Entity) *metadata.Entity
}

func afterWriteCases() []afterWriteCase {
	return []afterWriteCase{
		{"документ", func(tail string) (string, string) {
			return afterWriteDocEvents + fmt.Sprintf(afterWriteDocHandler, tail), ""
		}, afterWriteDocumentDoors(), func(doc, _ *metadata.Entity) *metadata.Entity { return doc }},
		{"справочник", func(tail string) (string, string) {
			return "", fmt.Sprintf(afterWriteCatalogModule, tail)
		}, afterWriteCatalogDoors(), func(_, goods *metadata.Entity) *metadata.Entity { return goods }},
	}
}

func TestAfterWriteEvent_RunsOnceAtTheEndOfEveryWrite(t *testing.T) {
	for _, c := range afterWriteCases() {
		t.Run(c.title, func(t *testing.T) {
			dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
				docModule, catalogModule := c.module("")
				s, doc, goods := afterWriteServer(t, db, docModule, catalogModule)
				for _, door := range c.doors {
					t.Run(door.name, func(t *testing.T) {
						id := seedAfterWrite(t, s, c.entity(doc, goods), door.seed)
						if refusal := door.open(t, s, nil, id); refusal != "" {
							t.Fatalf("операция не выполнена: %s", refusal)
						}
						if got := afterWriteJournal(t, s); len(got) != 1 || got[0] != door.want {
							t.Errorf("журнал:\n%s\nожидалась одна строка:\n%s", strings.Join(got, "\n"), door.want)
						}
					})
				}
			})
		})
	}
}

// Отказ обработчика отменяет всю операцию, а его текст доходит до того, кто её
// начал, — с любой двери.
func TestAfterWriteEvent_RefusalRollsBackTheWholeOperation(t *testing.T) {
	const refusal = "регистрация невозможна"
	for _, c := range afterWriteCases() {
		t.Run(c.title, func(t *testing.T) {
			dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
				docModule, catalogModule := c.module(` ВызватьИсключение "` + refusal + `";`)
				s, doc, goods := afterWriteServer(t, db, docModule, catalogModule)
				entity := c.entity(doc, goods)
				for _, door := range c.doors {
					t.Run(door.name, func(t *testing.T) {
						id := seedAfterWrite(t, s, entity, door.seed)
						before := afterWriteState(t, s, entity)
						if got := door.open(t, s, nil, id); !strings.Contains(got, refusal) {
							t.Errorf("текст отказа не показан: %q", got)
						}
						if after := afterWriteState(t, s, entity); after != before {
							t.Errorf("состояние изменилось:\nбыло  %s\nстало %s", before, after)
						}
					})
				}
			})
		})
	}
}

// Права роли не ограничивают обработчик: менеджер, которому журнал не виден,
// записывает объект так же, как администратор, — с любой двери.
func TestAfterWriteEvent_RunsWithServerRightsOnEveryDoor(t *testing.T) {
	ops := []string{"read", "write", "post", "unpost", "delete"}
	manager := &auth.User{Login: "manager", Roles: []*auth.Role{{Permissions: auth.Permission{
		Documents: map[string][]string{"Заказ": ops},
		Catalogs:  map[string][]string{"Товар": ops},
	}}}}
	for _, c := range afterWriteCases() {
		t.Run(c.title, func(t *testing.T) {
			dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
				docModule, catalogModule := c.module(`
 Зап = Новый Запрос;
 Зап.Текст = "ВЫБРАТЬ Ж.Наименование КАК Наименование ИЗ Справочник.ЖурналТеста КАК Ж";
 Если Зап.Выполнить().Количество() <> 1 Тогда ВызватьИсключение "журнал не виден обработчику"; КонецЕсли;
 Если ТекущийПользователь().Имя <> "manager" Тогда ВызватьИсключение "текущий пользователь потерян"; КонецЕсли;`)
				s, doc, goods := afterWriteServer(t, db, docModule, catalogModule)
				for _, door := range c.doors {
					t.Run(door.name, func(t *testing.T) {
						id := seedAfterWrite(t, s, c.entity(doc, goods), door.seed)
						if refusal := door.open(t, s, manager, id); refusal != "" {
							t.Fatalf("операция не выполнена: %s", refusal)
						}
						if got := afterWriteJournal(t, s); len(got) != 1 || got[0] != door.want {
							t.Errorf("журнал:\n%s\nожидалась одна строка:\n%s", strings.Join(got, "\n"), door.want)
						}
					})
				}
			})
		})
	}
}

// runAfterWriteDSL выполняет обработку и возвращает журнал.
func runAfterWriteDSL(t *testing.T, s *Server, ctx context.Context, body string) ([]string, error) {
	t.Helper()
	_, err := runWritePostProcessor(t, s, ctx, "Процедура Выполнить()\n"+body+"\nКонецПроцедуры")
	return afterWriteJournal(t, s), err
}

func afterWriteGoods(t *testing.T, s *Server, goods *metadata.Entity) map[string]any {
	t.Helper()
	rows, err := s.store.List(context.Background(), goods.Name, goods, storage.ListParams{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("строки справочника: %v, %v", rows, err)
	}
	return rows[0]
}

// ЭтотОбъект в обработчике — записанный объект: свои ссылки с представлением,
// стандартные реквизиты и то, что модуль передал вместе с объектом, не объявляя
// реквизита. Присваивания обработчика в базу не попадают.
func TestAfterWriteEvent_ObjectIsTheStoredOne(t *testing.T) {
	dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
		s, _, goods := afterWriteServer(t, db, "", `
Процедура ПриЗаписи()
 ЭтотОбъект.Прежний = "прежний артикул";
КонецПроцедуры
Процедура ПослеЗаписи()
 Если ЭтотОбъект.ЭтоГруппа Тогда Возврат; КонецЕсли;
 Ж = Справочники.ЖурналТеста.Создать();
 Ж.Наименование = Строка(ЭтотОбъект.Ссылка) + "/" + ЭтотОбъект.Ссылка.ПолучитьОбъект().Артикул
  + "/" + ЭтотОбъект.Родитель.Наименование + "/" + ЭтотОбъект.Родитель.Артикул + "/" + ЭтотОбъект.Родитель.ПолучитьОбъект().Артикул;
 Ж.Объект = ЭтотОбъект.Отправитель + "/" + ЭтотОбъект.Прежний;
 Ж.Записать();
 ЭтотОбъект.Артикул = "не попадёт в базу";
КонецПроцедуры`)
		got, err := runAfterWriteDSL(t, s, context.Background(), `
 Г = Справочники.Товар.Создать(); Г.Наименование = "Напитки"; Г.Артикул = "Г-1"; Г.ЭтоГруппа = Истина;
 Группа = Г.Записать();
 Т = Справочники.Товар.Создать(); Т.Наименование = "чай"; Т.Артикул = "А-1"; Т.Родитель = Группа; Т.Отправитель = "1С";
 Т.Записать();`)
		if err != nil {
			t.Fatal(err)
		}
		if want := "чай/А-1/Напитки/Г-1/Г-1 | 1С/прежний артикул"; len(got) != 1 || got[0] != want {
			t.Errorf("журнал %q, ожидалось %q", got, want)
		}
		rows, err := s.store.List(context.Background(), goods.Name, goods, storage.ListParams{ExcludeFolders: true})
		if err != nil || len(rows) != 1 || rows[0]["Артикул"] != "А-1" {
			t.Errorf("присваивание обработчика попало в базу: %v, %v", rows, err)
		}
	})
}

// Из обработчика объект можно дозаписать, но по условию; записать сам снимок,
// добавить движения, записывать объект по кругу или удалить его нельзя — и об
// этом сказано словами, а запись откатывается.
func TestAfterWriteEvent_RefusesWhatCannotWork(t *testing.T) {
	tests := []struct{ name, handler, want string }{
		{"запись снимка", `ЭтотОбъект.Записать();`, "недоступно в ПослеЗаписи"},
		{"движения", `Дв = Движения.ОстаткиТеста.Добавить(); Дв.Количество = 1;`, "Движения.ОстаткиТеста"},
		{"запись по кругу", `Об = ЭтотОбъект.Ссылка.ПолучитьОбъект(); Об.Записать();`, "вложенность записей превысила"},
		{"удаление записываемого", `ЭтотОбъект.Ссылка.Удалить();`, "обработчик удалил объект"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
				module := "Процедура ПослеЗаписи()\n" + test.handler + "\nКонецПроцедуры"
				s, doc, goods := afterWriteServer(t, db, module, module)
				for entity, body := range map[*metadata.Entity]string{
					doc:   `Д = Документы.Заказ.Создать(); Д.Номер = "1"; Д.Записать();`,
					goods: `Т = Справочники.Товар.Создать(); Т.Наименование = "чай"; Т.Записать();`,
				} {
					_, err := runAfterWriteDSL(t, s, context.Background(), body)
					if err == nil || !strings.Contains(err.Error(), test.want) {
						t.Errorf("%s: ошибка %v, ожидалось %q", entity.Name, err, test.want)
					}
					rows, err := db.List(context.Background(), entity.Name, entity, storage.ListParams{})
					if err != nil || len(rows) != 0 {
						t.Errorf("%s: запись не отменена: %v, %v", entity.Name, rows, err)
					}
				}
			})
		})
	}
}

// Обработчик вправе дозаписать объект по условию. Версия, с которой объект
// остаётся у вызывающего, — та, что после обработчика: следующая запись того же
// объекта не должна упереться в «изменён другим пользователем».
func TestAfterWriteEvent_RewritingTheObjectKeepsItWritable(t *testing.T) {
	dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
		s, doc, goods := afterWriteServer(t, db, `
Процедура ПослеЗаписи()
 Если ЭтотОбъект.Ввод <> "дописать" Тогда Возврат; КонецЕсли;
 Об = ЭтотОбъект.Ссылка.ПолучитьОбъект(); Об.Ввод = "дописано";
 Если ЭтотОбъект.Проведен Тогда Об.Провести(); Иначе Об.Записать(); КонецЕсли;
КонецПроцедуры`, `
Процедура ПослеЗаписи()
 Если ЭтотОбъект.Артикул <> "дописать" Тогда Возврат; КонецЕсли;
 Об = ЭтотОбъект.Ссылка.ПолучитьОбъект(); Об.Артикул = "дописано"; Об.Записать();
КонецПроцедуры`)
		for _, test := range []struct {
			name, body string
			entity     *metadata.Entity
			field      string
		}{
			{"документ: записать", `Д = Документы.Заказ.Создать(); Д.Номер = "1"; Д.Ввод = "дописать"; Д.Записать(); Д.Ввод = "ещё"; Д.Записать();`, doc, "Ввод"},
			{"документ: провести", `Д = Документы.Заказ.Создать(); Д.Номер = "1"; Д.Ввод = "дописать"; Д.Провести(); Д.Ввод = "ещё"; Д.Провести();`, doc, "Ввод"},
			{"справочник", `Т = Справочники.Товар.Создать(); Т.Наименование = "чай"; Т.Артикул = "дописать"; Т.Записать(); Т.Артикул = "ещё"; Т.Записать();`, goods, "Артикул"},
		} {
			t.Run(test.name, func(t *testing.T) {
				seedAfterWrite(t, s, test.entity, seedNone)
				if _, err := runAfterWriteDSL(t, s, context.Background(), test.body); err != nil {
					t.Fatal(err)
				}
				rows, err := db.List(context.Background(), test.entity.Name, test.entity, storage.ListParams{})
				if err != nil || len(rows) != 1 {
					t.Fatalf("строки: %v, %v", rows, err)
				}
				version, err := db.EntityVersion(context.Background(), test.entity.Name, uuid.MustParse(fmt.Sprint(rows[0]["id"])))
				if err != nil || rows[0][test.field] != "ещё" || version != 3 {
					t.Errorf("%v, версия %d, %v; ожидалось «ещё» и версия 3", rows[0], version, err)
				}
			})
		}
	})
}

// Отказ, перехваченный модулем, оставляет объект пригодным для повторной записи —
// и сам по себе, и внутри транзакции модуля.
func TestAfterWriteEvent_RefusedObjectCanBeWrittenAgain(t *testing.T) {
	dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
		handler := func(field string) string {
			return `
Процедура ПослеЗаписи()
 Ж = Справочники.ЖурналТеста.Создать(); Ж.Наименование = ЭтотОбъект.` + field + `; Ж.Записать();
 Если ЭтотОбъект.` + field + ` = "плохо" Тогда ВызватьИсключение "нельзя"; КонецЕсли;
КонецПроцедуры`
		}
		s, doc, goods := afterWriteServer(t, db, handler("Ввод"), handler("Артикул"))
		for _, test := range []struct {
			name, body string
			entity     *metadata.Entity
		}{
			{"документ: записать", `О = Документы.Заказ.Создать(); О.Номер = "1"; О.Ввод = "плохо";
 Попытка О.Записать(); Исключение О.Ввод = "хорошо"; КонецПопытки; О.Записать(); О.Записать();`, doc},
			{"документ: провести", `О = Документы.Заказ.Создать(); О.Номер = "1"; О.Ввод = "плохо";
 Попытка О.Провести(); Исключение О.Ввод = "хорошо"; КонецПопытки; О.Провести(); О.Провести();`, doc},
			{"справочник", `О = Справочники.Товар.Создать(); О.Наименование = "чай"; О.Артикул = "плохо";
 Попытка О.Записать(); Исключение О.Артикул = "хорошо"; КонецПопытки; О.Записать(); О.Записать();`, goods},
		} {
			for _, inTransaction := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/в транзакции модуля=%v", test.name, inTransaction), func(t *testing.T) {
					seedAfterWrite(t, s, test.entity, seedNone)
					body := test.body
					if inTransaction {
						body = "НачатьТранзакцию();\n" + body + "\nЗафиксироватьТранзакцию();"
					}
					got, err := runAfterWriteDSL(t, s, context.Background(), body)
					if err != nil {
						t.Fatal(err)
					}
					if want := "[хорошо |  хорошо | ]"; len(got) != 2 || !strings.HasPrefix(got[0], "хорошо") || !strings.HasPrefix(got[1], "хорошо") {
						t.Errorf("журнал %q, ожидалось %s", got, want)
					}
					rows, err := db.List(context.Background(), test.entity.Name, test.entity, storage.ListParams{})
					if err != nil || len(rows) != 1 {
						t.Errorf("строки: %v, %v", rows, err)
					}
				})
			}
		}
	})
}

// Запись другого объекта из обработчика вызывает и его событие: цепочка
// завершается в одной транзакции.
func TestAfterWriteEvent_ChainsThroughOtherObjects(t *testing.T) {
	dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
		s, _, goods := afterWriteServer(t, db, `
Процедура ПослеЗаписи()
 Т = Справочники.Товар.Создать(); Т.Наименование = "из заказа"; Т.Артикул = ЭтотОбъект.Ввод; Т.Записать();
КонецПроцедуры`, `
Процедура ПослеЗаписи()
 Ж = Справочники.ЖурналТеста.Создать(); Ж.Наименование = ЭтотОбъект.Наименование; Ж.Объект = ЭтотОбъект.Артикул; Ж.Записать();
КонецПроцедуры`)
		got, err := runAfterWriteDSL(t, s, context.Background(), `Д = Документы.Заказ.Создать(); Д.Номер = "1"; Д.Ввод = "А-7"; Д.Провести();`)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0] != "из заказа | А-7" || afterWriteGoods(t, s, goods)["Артикул"] != "А-7" {
			t.Errorf("журнал %q", got)
		}
	})
}

// Одноимённое событие формы и событие объекта — разные: первое исполняется
// после фиксации и только из этой формы, второе — в транзакции и отовсюду.
func TestAfterWriteEvent_IsNotTheFormEvent(t *testing.T) {
	dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
		s, _, goods := afterWriteServer(t, db, "", fmt.Sprintf(afterWriteCatalogModule, ""))
		button := &metadata.FormElement{Kind: metadata.FormElementButton, Name: "Кнопка",
			Handlers: map[metadata.FormEventType]string{metadata.FormEventOnClick: "Нажатие"}}
		form := managedObjectForm(fieldEl("Наименование", "Объект.Наименование"), fieldEl("Артикул", "Объект.Артикул"), button)
		form.EntityName = goods.Name
		form.Handlers = map[metadata.FormEventType]string{metadata.FormEventAfterWrite: "ПослеЗаписи"}
		form.ProgramAST = mustParse(t, `
Процедура ПослеЗаписи()
 Сообщить("форма: " + Объект.Артикул);
КонецПроцедуры
Процедура Нажатие()
 Объект.Записать();
КонецПроцедуры`)
		goods.Forms = []*metadata.FormModule{form}

		id := seedAfterWrite(t, s, goods, seedDraft)
		w := postUI(t, s, nil, "/ui/catalog/Товар/"+id.String(), url.Values{"_version": {"1"}, "Наименование": {"чай"}, "Артикул": {"стало"}})
		if w.Code != http.StatusSeeOther {
			t.Fatalf("HTTP %d: %s", w.Code, afterWriteErrorBlock.FindString(w.Body.String()))
		}
		if got := afterWriteJournal(t, s); len(got) != 1 || !strings.HasPrefix(got[0], "база чай/стало+W") {
			t.Errorf("событие объекта: %q", got)
		}
		if messages := s.messages.List(""); len(messages) != 1 || messages[0].Text != "форма: стало+W" {
			t.Errorf("событие формы: %v", messages)
		}

		// Объект.Записать() в обработчике формы — та же запись объекта.
		id = seedAfterWrite(t, s, goods, seedDraft)
		w = postUI(t, s, nil, "/ui/catalog/Товар/form-event", url.Values{"_element": {"Кнопка"}, "_event": {string(metadata.FormEventOnClick)},
			"_kind": {"object"}, "_id": {id.String()}, "_version": {"1"}, "Наименование": {"чай"}, "Артикул": {"кнопкой"}})
		if resp := decodeFormEventResponse(t, w.Body.Bytes()); !resp.OK {
			t.Fatalf("обработчик формы: %s", resp.Error)
		}
		if got := afterWriteJournal(t, s); len(got) != 1 || !strings.HasPrefix(got[0], "база чай/кнопкой+W") {
			t.Errorf("событие объекта из обработчика формы: %q", got)
		}
	})
}

// Физическое удаление — не запись: для него есть ПередУдалением/ПослеУдаления.
func TestAfterWriteEvent_DoesNotRunOnPhysicalDelete(t *testing.T) {
	dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
		s, _, goods := afterWriteServer(t, db, "", fmt.Sprintf(afterWriteCatalogModule, ""))
		id := seedAfterWrite(t, s, goods, seedDraft)
		if refusal := uiDoor("/ui/catalog/Товар/{id}/delete", nil)(t, s, nil, id); refusal != "" {
			t.Fatal(refusal)
		}
		rows, err := db.List(context.Background(), goods.Name, goods, storage.ListParams{})
		if err != nil || len(rows) != 0 {
			t.Fatalf("строка не удалена: %v, %v", rows, err)
		}
		if got := afterWriteJournal(t, s); len(got) != 0 {
			t.Errorf("журнал %q, ожидался пустой", got)
		}
	})
}

// Маска полей действует и на серверный код: запрос из обработчика её соблюдает.
// ЭтотОбъект держит записанные значения — иначе запись менеджером с маской
// отправляла бы в обмен звёздочки вместо данных.
func TestAfterWriteEvent_FieldMaskDoesNotHideTheWrittenObject(t *testing.T) {
	user := &auth.User{Login: "manager", Roles: []*auth.Role{{Permissions: auth.Permission{
		Catalogs: map[string][]string{"Товар": {"read", "write", "delete"}},
		FieldAccess: auth.FieldAccess{Catalogs: map[string]auth.FieldPolicies{
			"Товар": {"Артикул": {Read: "mask_tail", Keep: 2}},
		}},
	}}}}
	dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
		s, _, goods := afterWriteServer(t, db, "", fmt.Sprintf(afterWriteCatalogModule, ""))
		for _, door := range []afterWriteDoor{
			// Закрытый маской реквизит форма не меняет: к прежнему значению
			// добавляет своё только ПриЗаписи.
			{"форма: записать", seedDraft, uiDoor("/ui/catalog/Товар/{id}", url.Values{"_version": {"1"}, "Наименование": {"чай"}, "Артикул": {"стало"}}),
				"база чай/••••••+W/живой | объект чай/было+W+W/живой"},
			{"список: пометить", seedDraft, uiDoor("/ui/catalog/Товар/{id}/delete?mark=1", nil),
				"база чай/••••+W/помечен | объект чай/было+W/помечен"},
		} {
			t.Run(door.name, func(t *testing.T) {
				id := seedAfterWrite(t, s, goods, door.seed)
				if refusal := door.open(t, s, user, id); refusal != "" {
					t.Fatal(refusal)
				}
				if got := afterWriteJournal(t, s); len(got) != 1 || got[0] != door.want {
					t.Errorf("журнал:\n%s\nожидалось:\n%s", strings.Join(got, "\n"), door.want)
				}
			})
		}
	})
}
