package entityservice

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/ivantit66/onebase/internal/dsl/interpreter"
	"github.com/ivantit66/onebase/internal/metadata"
	"github.com/ivantit66/onebase/internal/runtime"
)

// Событие модуля объекта «ПослеЗаписи» (AfterWrite).
//
// ПриЗаписи исполняется ДО окончательной записи: запрос из него видит прежнюю
// версию объекта, а при частичной записи (PUT в REST v2) непереданные реквизиты
// у ЭтотОбъект пустые. Код, которому нужен результат записи, — регистрация
// изменения для обмена, журнал, пересчёт связанных данных — из ПриЗаписи
// получал не то, что в итоге оказывалось в базе.
//
// «ПослеЗаписи» исполняется последним шагом операции внутри ещё открытой
// транзакции: шапка, табличные части, движения и признак проведения уже в базе.
// Обработчик видит их и запросом, и через ЭтотОбъект, а ВызватьИсключение
// откатывает операцию целиком. На одну операцию — один вызов.
//
// Дверей записи несколько: Save (форма, REST, ИИ, справочники из DSL), Unpost, а
// также документы из DSL, проведение из списка и пометка на удаление, которые
// ведут транзакцию сами и зовут AfterWrite. Загрузка пакета обмена обработчики
// записи не выполняет — ни ПриЗаписи, ни «ПослеЗаписи».

// maxAfterWriteDepth — предел вложенности «ПослеЗаписи». Обработчик вправе
// записывать другие объекты, у которых есть свой обработчик, но запись того же
// объекта без условия выхода вызывала бы его бесконечно. Глубина вызовов
// интерпретатора от этого не спасает: каждая запись начинает счёт заново, и
// переполнился бы стек процесса — мимо Попытки. Реальные цепочки короче на
// порядок.
const maxAfterWriteDepth = 100

type afterWriteDepthKey struct{}

type afterWriteObjectKey struct{}

// IsAfterWriteObject сообщает, что obj — снимок записанного объекта, переданный
// обработчику «ПослеЗаписи». Записывать его самого нельзя: это та же запись, из
// которой обработчик вызван.
func IsAfterWriteObject(ctx context.Context, obj *runtime.Object) bool {
	current, ok := ctx.Value(afterWriteObjectKey{}).(*runtime.Object)
	return ok && current == obj
}

// AfterWriteResult — итог «ПослеЗаписи» для вызывающих, которые ведут запись и
// её транзакцию сами.
type AfterWriteResult struct {
	// DSLError != "" — обработчик отказал. Транзакцию открыл вызывающий, он же
	// обязан её откатить: вернуть ошибку из своей области.
	DSLError    string
	DSLMessages []string
}

// AfterWrite исполняет «ПослеЗаписи» объекта, уже записанного в транзакции
// txCtx. hookObjects — ЭтотОбъект остальных обработчиков этой операции в порядке
// их вызова; nil пропускается. От них обработчик получает значения, которых нет
// в базе (см. carryUndeclaredFields).
func (s *Service) AfterWrite(txCtx context.Context, entity *metadata.Entity, id uuid.UUID, hookObjects ...*runtime.Object) (AfterWriteResult, error) {
	var result AfterWriteResult
	if s.Reg == nil || s.Reg.GetProcedure(entity.Name, "AfterWrite") == nil {
		return result, nil
	}
	locks := runtime.LockCollectorFromContext(txCtx)
	if locks == nil {
		// Область блокировок живёт до конца транзакции вызывающего. Если он её
		// не завёл, отпустить их можно только здесь: внутрипроцессные мьютексы,
		// оставшиеся без владельца, не освободил бы никто.
		locks = runtime.NewLockCollectorIn(txCtx)
		defer locks.ReleaseAll()
	}
	if err := s.runAfterWriteHook(txCtx, entity, id, &result.DSLMessages, locks, hookObjects...); err != nil {
		var hookErr *hookRunError
		if errors.As(err, &hookErr) {
			result.DSLError = interpreter.FormatUserError(hookErr.err)
			return result, nil
		}
		return result, err
	}
	return result, nil
}

func (s *Service) runAfterWriteHook(
	txCtx context.Context,
	entity *metadata.Entity,
	id uuid.UUID,
	messages *[]string,
	locks *runtime.LockCollector,
	hookObjects ...*runtime.Object,
) error {
	proc := s.Reg.GetProcedure(entity.Name, "AfterWrite")
	if proc == nil {
		return nil
	}
	depth, _ := txCtx.Value(afterWriteDepthKey{}).(int)
	if depth >= maxAfterWriteDepth {
		return &hookRunError{err: fmt.Errorf(
			"ПослеЗаписи(%s): вложенность записей превысила %d — обработчик, вероятно, каждый раз снова записывает тот же объект. "+
				"Меняйте реквизиты в ПриЗаписи или записывайте объект повторно только по условию", entity.Name, maxAfterWriteDepth)}
	}
	obj, err := s.storedHookObject(txCtx, entity, id, "ПослеЗаписи")
	if err != nil {
		return err
	}
	if obj == nil {
		return nil // обработчик записи сам удалил объект — звать не о чем
	}
	setStandardAttributes(entity, obj)
	carryUndeclaredFields(obj, hookObjects)

	ctx := context.WithValue(txCtx, afterWriteDepthKey{}, depth+1)
	ctx = context.WithValue(ctx, afterWriteObjectKey{}, obj)
	for _, hookObject := range hookObjects {
		ctx = inheritHookObjectState(ctx, obj, hookObject)
	}
	if s.ServerCodeContext != nil {
		ctx = s.ServerCodeContext(ctx)
	}
	if err := s.runStoredObjectHook(ctx, entity, obj, proc, messages, locks); err != nil {
		return err
	}
	// Дверь записи сейчас вернёт версию объекта. Если обработчик его удалил,
	// возвращать нечего, и вместо причины наружу ушло бы «no rows in result set».
	if _, err := s.Store.EntityVersion(txCtx, entity.Name, id); errors.Is(err, sql.ErrNoRows) {
		return &hookRunError{err: fmt.Errorf("ПослеЗаписи(%s): обработчик удалил объект, который записывается", entity.Name)}
	}
	return nil
}

// setStandardAttributes называет стандартные реквизиты так, как их пишут в
// модулях: в прочитанной строке они лежат под именами служебных колонок, и
// ЭтотОбъект.ПометкаУдаления отвечал бы «Неопределено». Объявленный реквизит с
// тем же именем старше стандартного.
func setStandardAttributes(entity *metadata.Entity, obj *runtime.Object) {
	set := func(value any, names ...string) {
		for _, name := range names {
			if !hasDeclaredField(entity, name) {
				obj.Set(name, value)
			}
		}
	}
	obj.DeletionMark = postedFlag(obj.Fields["deletion_mark"])
	set(obj.DeletionMark, "ПометкаУдаления", "DeletionMark")
	if entity.Kind == metadata.KindDocument {
		obj.Posted = postedFlag(obj.Fields["posted"])
		set(obj.Posted, "Проведен", "Проведён", "Posted")
	}
	if entity.Hierarchical {
		set(postedFlag(obj.Fields["is_folder"]), "ЭтоГруппа", "IsFolder")
		var parent any
		if raw := obj.Fields["parent_id"]; raw != nil {
			if parentID, err := uuid.Parse(fmt.Sprint(raw)); err == nil && parentID != uuid.Nil {
				parent = &interpreter.Ref{UUID: parentID.String(), Type: entity.Name, Kind: entity.Kind}
			}
		}
		set(parent, "Родитель", "Parent")
	}
}

func hasDeclaredField(entity *metadata.Entity, name string) bool {
	for _, field := range entity.Fields {
		if strings.EqualFold(field.Name, name) {
			return true
		}
	}
	return false
}

// carryUndeclaredFields переносит в снимок значения, которых нет в метаданных.
// Их кладут на объект перед записью и в остальных обработчиках операции, чтобы
// передать обстоятельства: «загружено обменом», прежнее значение реквизита,
// «документ был проведён». В базе их нет, поэтому перечитанный объект их бы
// потерял, а при отмене проведения и пометке прежнее состояние больше узнать
// неоткуда: ПриЗаписи там не вызывается. Одно имя в нескольких обработчиках —
// остаётся последнее присваивание. Всё, что в базе есть, берётся из неё:
// присваивание стандартному реквизиту состояние объекта не меняет.
func carryUndeclaredFields(obj *runtime.Object, hookObjects []*runtime.Object) {
	stored := make(map[string]struct{}, len(obj.Fields))
	for key := range obj.Fields {
		stored[strings.ToLower(key)] = struct{}{}
	}
	for _, hookObject := range hookObjects {
		if hookObject == nil {
			continue
		}
		for key, value := range hookObject.Fields {
			if _, ok := stored[strings.ToLower(key)]; !ok {
				obj.Set(key, value)
			}
		}
	}
}
