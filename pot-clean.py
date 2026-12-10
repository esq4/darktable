#!/usr/bin/env python3
"""
Скрипт для исправления файлов .pot (gettext).

Критерий ошибки: ЗАПИСЬ (entry) содержит атрибут ', c-format'
                 И НЕ содержит 'msgid_plural'.

Метод исправления: удалить подстроку ', c-format' (вместе с запятой
                   и предшествующим пробелом).
  - если после удаления в строке '#,' не осталось других флагов —
    удалить всю строку '#,' целиком;
  - если остались другие флаги — оставить строку без ', c-format'.
"""

import re
import sys


FLAGS_LINE_RE = re.compile(r'^\s*#,')


def split_entries(text: str):
    """
    Разбивает текст .pot на записи, сохраняя пустые строки-разделители.

    Возвращает список элементов, где каждый элемент — либо
    ('entry', [строки записи]), либо ('blank', [строка]).
    """
    items = []
    current = []

    for line in text.splitlines(keepends=True):
        if line.strip() == '':
            if current:
                items.append(('entry', current))
                current = []
            items.append(('blank', [line]))
        else:
            current.append(line)

    if current:
        items.append(('entry', current))

    return items


def strip_c_format_from_flags_line(line: str):
    """
    Удаляет подстроку ', c-format' из строки флагов '#,'.

    Возвращает:
      - (new_line, True)  — если строка изменена и её надо оставить;
      - (None, True)      — если строку нужно удалить целиком;
      - (line, False)     — если строка не изменялась.
    """
    if not FLAGS_LINE_RE.match(line):
        return line, False

    # Ищем подстроку ", c-format" (запятая + пробел + c-format).
    # Допускаем варианты с несколькими пробелами после запятой.
    pattern = re.compile(r',\s+c-format\b')
    if not pattern.search(line):
        return line, False

    new_line = pattern.sub('', line)

    # Отделяем окончание строки (перевод строки)
    content = new_line.rstrip('\r\n')
    newline = new_line[len(content):]

    # Проверяем, остались ли ещё флаги в строке '#,'
    # (то есть что-то кроме '#,' и пробелов)
    after_hash = content[2:]  # отрезаем '#,'
    remaining_flags = after_hash.replace(' ', '').strip(',')

    if remaining_flags == '':
        # Флагов не осталось — удаляем строку целиком
        return None, True

    # Нормализуем: убираем лишние пробелы/запятые в конце
    # (например, "#, fuzzy, " -> "#, fuzzy")
    content = content.rstrip()
    content = content.rstrip(',')
    return content + newline, True


def fix_pot_file(input_path: str, output_path: str = None) -> int:
    if output_path is None:
        output_path = input_path

    with open(input_path, 'r', encoding='utf-8') as f:
        text = f.read()

    items = split_entries(text)
    fixed_count = 0

    for kind, payload in items:
        if kind != 'entry':
            continue

        lines = payload

        # Критерий: запись содержит ', c-format' и НЕ содержит 'msgid_plural'
        has_c_format = any(
            FLAGS_LINE_RE.match(ln) and re.search(r',\s+c-format\b', ln)
            for ln in lines
        )
        has_msgid_plural = any(
            ln.lstrip().startswith('msgid_plural') for ln in lines
        )

        if not has_c_format or has_msgid_plural:
            continue

        # Исправляем: убираем ', c-format' из строк флагов
        new_lines = []
        changed = False
        for ln in lines:
            new_ln, was_changed = strip_c_format_from_flags_line(ln)
            if was_changed:
                changed = True
                if new_ln is not None:
                    new_lines.append(new_ln)
                # если new_ln is None — строку пропускаем (удаляем)
            else:
                new_lines.append(ln)

        if changed:
            fixed_count += 1
            payload[:] = new_lines

    # Собираем текст обратно
    out_lines = []
    for kind, payload in items:
        out_lines.extend(payload)

    with open(output_path, 'w', encoding='utf-8') as f:
        f.write(''.join(out_lines))

    return fixed_count


def main():
    if len(sys.argv) < 2:
        print(f"Использование: {sys.argv[0]} <файл.pot> [<выходной_файл.pot>]")
        sys.exit(1)

    input_file = sys.argv[1]
    output_file = sys.argv[2] if len(sys.argv) > 2 else None

    try:
        count = fix_pot_file(input_file, output_file)
        print(f"Готово. Исправлено записей: {count}")
        if output_file:
            print(f"Результат сохранён в: {output_file}")
        else:
            print(f"Файл перезаписан: {input_file}")
    except FileNotFoundError:
        print(f"Ошибка: файл '{input_file}' не найден.")
        sys.exit(1)
    except Exception as e:
        print(f"Ошибка при обработке: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()