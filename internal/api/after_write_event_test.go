package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ivantit66/onebase/internal/auth"
	"github.com/ivantit66/onebase/internal/dbtest"
	"github.com/ivantit66/onebase/internal/dsl/ast"
	"github.com/ivantit66/onebase/internal/dsl/interpreter"
	"github.com/ivantit66/onebase/internal/metadata"
	"github.com/ivantit66/onebase/internal/runtime"
	"github.com/ivantit66/onebase/internal/storage"
	"github.com/ivantit66/onebase/internal/ui"
)

// «ПослеЗаписи» через REST. Частичный PUT — случай, ради которого обработчику
// нужен записанный объект: в ПриЗаписи непереданные реквизиты пустые, а здесь
// ЭтотОбъект обязан быть полным.
func TestAfterWriteEvent_REST(t *testing.T) {
	const refused = "отказать"
	dbtest.ForEachDialect(t, func(t *testing.T, db *storage.DB) {
		ctx := context.Background()
		doc := &metadata.Entity{Name: "Заказ", Kind: metadata.KindDocument, Posting: true,
			Fields:     []metadata.Field{{Name: "Номер", Type: metadata.FieldTypeString}, {Name: "Ввод", Type: metadata.FieldTypeString}},
			TableParts: []metadata.TablePart{{Name: "Товары", Fields: []metadata.Field{{Name: "Товар", Type: metadata.FieldTypeString}}}},
		}
		goods := &metadata.Entity{Name: "Товар", Kind: metadata.KindCatalog,
			Fields: []metadata.Field{{Name: "Наименование", Type: metadata.FieldTypeString}, {Name: "Ввод", Type: metadata.FieldTypeString}},
		}
		journal := &metadata.Entity{Name: "ЖурналТеста", Kind: metadata.KindCatalog,
			Fields: []metadata.Field{{Name: "Наименование", Type: metadata.FieldTypeString}},
		}
		entities := []*metadata.Entity{doc, goods, journal}
		if err := db.Migrate(ctx, entities); err != nil {
			t.Fatal(err)
		}
		module := func(text string) string {
			return `
Процедура ПослеЗаписи()
 Ж = Справочники.ЖурналТеста.Создать(); Ж.Наименование = ` + text + `; Ж.Записать();
 Сообщить("записано: " + ЭтотОбъект.Ввод);
 Если ЭтотОбъект.Ввод = "` + refused + `" Тогда ВызватьИсключение "регистрация невозможна"; КонецЕсли;
КонецПроцедуры`
		}
		reg := runtime.NewRegistry()
		reg.Load(runtime.LoadOptions{Entities: entities, Programs: map[string]*ast.Program{
			doc.Name: mustParseProgram(t, module(`ЭтотОбъект.Номер + "/" + ЭтотОбъект.Ввод + "/" + ?(ЭтотОбъект.Проведен, "проведен", "черновик") + "/строк " + ЭтотОбъект.Товары.Количество() + ?(ЭтотОбъект.БылПроведен = Истина, "/был проведен", "")`)+`
Процедура ОбработкаУдаленияПроведения()
 ЭтотОбъект.БылПроведен = Истина;
КонецПроцедуры`),
			goods.Name: mustParseProgram(t, module(`ЭтотОбъект.Наименование + "/" + ЭтотОбъект.Ввод`)),
		}})
		interp := interpreter.New()
		interp.LookupProc = reg.GetModuleProc
		repo := auth.NewRepo(db)
		if err := repo.EnsureSchema(ctx); err != nil {
			t.Fatal(err)
		}
		front := ui.New(reg, db, interp, repo, ui.Config{}, nil)
		t.Cleanup(front.Close)
		handler := New(reg, db, interp, repo, "", 0, Config{}, front, nil).Handler()

		const partial = `{"Ввод":"стало"}`
		for _, test := range []struct {
			name, method, path, body string
			entity                   *metadata.Entity // nil — объект создаёт сам запрос
			posted                   bool
			want                     string
		}{
			{"v1: создать", "POST", "/documents/Заказ", `{"Номер":"7","Ввод":"стало"}`, nil, false, "7/стало/черновик/строк 0"},
			{"v1: частичная запись документа", "PUT", "/documents/Заказ/{id}", partial, doc, false, "7/стало/черновик/строк 1"},
			{"v1: частичная запись справочника", "PUT", "/catalogs/Товар/{id}", partial, goods, false, "чай/стало"},
			{"v1: провести", "POST", "/documents/Заказ/{id}/post", partial, doc, false, "7/стало/проведен/строк 1"},
			{"v2: создать", "POST", "/api/v2/document/Заказ", `{"Номер":"7","Ввод":"стало"}`, nil, false, "7/стало/черновик/строк 0"},
			{"v2: частичная запись документа", "PUT", "/api/v2/document/Заказ/{id}", partial, doc, false, "7/стало/черновик/строк 1"},
			{"v2: частичная запись справочника", "PUT", "/api/v2/catalog/Товар/{id}", partial, goods, false, "чай/стало"},
			{"v2: провести", "POST", "/api/v2/document/Заказ/{id}/post", partial, doc, false, "7/стало/проведен/строк 1"},
			{"v2: частичная запись проведённого", "PUT", "/api/v2/document/Заказ/{id}", partial, doc, true, "7/стало/черновик/строк 1/был проведен"},
			{"v2: отменить проведение", "POST", "/api/v2/document/Заказ/{id}/unpost", "", doc, true, "7/было/черновик/строк 1/был проведен"},
		} {
			for _, refuse := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/отказ=%v", test.name, refuse), func(t *testing.T) {
					for _, table := range []string{"заказ", "заказ_товары", "товар", "журналтеста"} {
						if _, err := db.Exec(ctx, "DELETE FROM "+table); err != nil {
							t.Fatal(err)
						}
					}
					id := uuid.New()
					stored := "было"
					if refuse && test.body == "" {
						stored = refused // запрос без тела: отказать обработчик может только по базе
					}
					if test.entity != nil {
						if err := db.Upsert(ctx, test.entity.Name, id, map[string]any{"Номер": "7", "Наименование": "чай", "Ввод": stored}, test.entity); err != nil {
							t.Fatal(err)
						}
					}
					if test.entity == doc {
						if err := db.UpsertTablePartRows(ctx, doc.Name, "Товары", id, []map[string]any{{"Товар": "чай"}}, doc.TableParts[0]); err != nil {
							t.Fatal(err)
						}
						if err := db.SetPosted(ctx, doc.Name, id, test.posted); err != nil {
							t.Fatal(err)
						}
					}
					body := test.body
					if refuse {
						body = strings.ReplaceAll(body, "стало", refused)
					}
					request := httptest.NewRequest(test.method, strings.ReplaceAll(test.path, "{id}", id.String()), strings.NewReader(body))
					request.Header.Set("Content-Type", "application/json")
					request.Header.Set("If-Match", `"1"`)
					response := httptest.NewRecorder()
					handler.ServeHTTP(response, request)

					rows, err := db.List(ctx, journal.Name, journal, storage.ListParams{})
					if err != nil {
						t.Fatal(err)
					}
					if refuse {
						if response.Code != http.StatusUnprocessableEntity || !strings.Contains(response.Body.String(), "регистрация невозможна") {
							t.Errorf("HTTP %d: %s; ожидался отказ обработчика", response.Code, response.Body.String())
						}
						if len(rows) != 0 {
							t.Errorf("журнал после отказа: %v", rows)
						}
						if test.entity == nil {
							created, err := db.List(ctx, doc.Name, doc, storage.ListParams{})
							if err != nil || len(created) != 0 {
								t.Errorf("запись не отменена: %v, %v", created, err)
							}
							return
						}
						row, err := db.GetByID(ctx, test.entity.Name, id, test.entity)
						if err != nil {
							t.Fatal(err)
						}
						version, err := db.EntityVersion(ctx, test.entity.Name, id)
						if err != nil || version != 1 || row["Ввод"] != stored || test.entity == doc && row["posted"] != test.posted {
							t.Errorf("запись не отменена: %v, версия %d, %v", row, version, err)
						}
						return
					}
					if response.Code != http.StatusOK && response.Code != http.StatusCreated {
						t.Fatalf("HTTP %d: %s", response.Code, response.Body.String())
					}
					if len(rows) != 1 || rows[0]["Наименование"] != test.want {
						t.Errorf("журнал %v, ожидалась одна строка %q", rows, test.want)
					}
					if !strings.Contains(response.Body.String(), "записано: ") {
						t.Errorf("сообщение обработчика не дошло до клиента: %s", response.Body.String())
					}
				})
			}
		}
	})
}
