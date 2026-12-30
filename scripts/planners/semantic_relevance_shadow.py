"""Shadow classifier with independently extracted base classifier and owner packages 3–9.

The legacy implementation remains the oracle. The base decision logic is independently copied here; packages 3–9 are independently applied in order.
"""
from __future__ import annotations

import re

from scripts.planners.semantic_owner_package_34_decisions import (
    OWNER_PACKAGE_34_DESK_QUALITY_EXCLUSIONS,
    OWNER_PACKAGE_34_KITCHEN_QUALITY_EXCLUSIONS,
    OWNER_PACKAGE_34_SMALL_KITCHEN_EXCLUSIONS,
)
from scripts.planners.semantic_owner_package_35_decisions import (
    OWNER_PACKAGE_35_SMALL_KITCHEN_PHOTO_EXCLUSIONS,
)
from scripts.planners.semantic_owner_package_36_decisions import (
    OWNER_PACKAGE_36_AVITO_ASSEMBLY_SERVICE_EXCLUSIONS,
    OWNER_PACKAGE_36_AVITO_CUSTOM_MANUFACTURING_COMMERCIAL,
)
from scripts.planners.semantic_owner_package_37_decisions import (
    OWNER_PACKAGE_37_COMMERCIAL,
    OWNER_PACKAGE_37_EXCLUSIONS,
    OWNER_PACKAGE_37_INFORMATIONAL,
)
from scripts.planners.semantic_owner_package_38_decisions import (
    OWNER_PACKAGE_38_COMMERCIAL,
    OWNER_PACKAGE_38_EXCLUSIONS,
    OWNER_PACKAGE_38_INFORMATIONAL,
)
from scripts.planners.semantic_owner_package_39_decisions import (
    OWNER_PACKAGE_39_COMMERCIAL,
    OWNER_PACKAGE_39_EXCLUSIONS,
    OWNER_PACKAGE_39_INFORMATIONAL,
)

from scripts.planners.semantic_owner_package_40_decisions import (
    OWNER_PACKAGE_40_COMMERCIAL,
    OWNER_PACKAGE_40_EXCLUSIONS,
    OWNER_PACKAGE_40_INFORMATIONAL,
)

from scripts.planners.semantic_owner_package_41_decisions import (
    OWNER_PACKAGE_41_COMMERCIAL,
    OWNER_PACKAGE_41_EXCLUSIONS,
    OWNER_PACKAGE_41_INFORMATIONAL,
)

from scripts.planners.semantic_owner_package_42_decisions import (
    OWNER_PACKAGE_42_COMMERCIAL,
    OWNER_PACKAGE_42_EXCLUSIONS,
    OWNER_PACKAGE_42_INFORMATIONAL,
)
from scripts.planners.semantic_owner_package_43_decisions import (
    OWNER_PACKAGE_43_COMMERCIAL,
    OWNER_PACKAGE_43_EXCLUSIONS,
    OWNER_PACKAGE_43_INFORMATIONAL,
)
from scripts.planners.semantic_owner_package_45_decisions import (
    OWNER_PACKAGE_45_COMMERCIAL,
    OWNER_PACKAGE_45_INFORMATIONAL,
    OWNER_PACKAGE_45_EXCLUSIONS,
)
from scripts.planners.semantic_owner_package_44_decisions import (
    OWNER_PACKAGE_44_COMMERCIAL,
    OWNER_PACKAGE_44_EXCLUSIONS,
    OWNER_PACKAGE_44_INFORMATIONAL,
)

from scripts.planners.semantic_relevance import (
    BRAND_PATTERNS,
    COMMERCIAL_RESEARCH,
    FURNITURE_TERMS,
    IRRELEVANT_PATTERNS,
    NAVIGATIONAL_PATTERNS,
    PRODUCT_CONTEXT,
    TRANSACTIONAL,
    _result,
)


def _classify_query_base_shadow(query: str) -> dict[str, str]:
    text = " ".join((query or "").casefold().split())
    # A standalone kitchen mixer is a fixture, not a furniture purchase;
    # resolve before price/intent rules can promote the query.
    if re.search(r"\bсмесител\w*\b", text) and re.search(r"\bкухн\w*\b", text) and not re.search(r"\b(?:мебел\w*|гарнитур\w*|столешниц\w*|шкаф\w*|фасад\w*|стол\w*)\b", text):
        return _result("irrelevant", "unrelated", "kitchen_fixture_not_furniture")
    if not text:
        return _result("uncertain", "ambiguous", "empty_query", "review")

    # Resolve non-furniture kitchen meanings before broad positive kitchen/design rules.
    # An explicit kitchen-set/furniture purchase remains relevant, including B2B demand.
    kitchen_furniture_override = re.search(
        r"\b(?:гарнитур\w*|мебел\w*|столешниц\w*|фасад\w*|кухонн\w+\s+(?:мебел\w*|гарнитур\w*))\b"
        r"|\b(?:купить|заказать|куплю)\s+(?:кухню|кухни)\b|\b(?:производств\w*|изготовлени\w*)\b.{0,15}\bкухн\w*\b",
        text,
    )
    if not kitchen_furniture_override:
        if re.search(r"\b(?:ресторан\w*|кафе|отел\w*|гостиниц\w*)\b", text):
            return _result("irrelevant", "unrelated", "restaurant_or_hospitality_not_furniture")
        if re.search(
            r"\b(?:ваканс\w*|работ\w*|работник\w*|повар\w*|зарплат\w*|резюме|персонал)\b",
            text,
        ) and re.search(r"\bкухн\w*\b", text):
            return _result("irrelevant", "unrelated", "kitchen_employment_not_furniture")
        if re.search(
            r"\b(?:блюд\w*|рецепт\w*|торт\w*|выпечк\w*|салат\w*|кулинар\w*|приготовлени\w*)\b",
            text,
        ) and re.search(r"\bкухн\w*\b", text):
            return _result("irrelevant", "unrelated", "food_content_not_furniture")
        if re.search(
            r"\b(?:итальянск\w*|японск\w*|французск\w*|корейск\w*|белорусск\w*|молдавск\w*|кавказск\w*|турецк\w*|татарск\w*|узбекск\w*|армянск\w*|сербск\w*|греческ\w*|индийск\w*|мексиканск\w*|азиатск\w*|европейск\w*|бурятск\w*|чеченск\w*|восточн\w*)\s+кухн\w*\b",
            text,
        ):
            return _result("irrelevant", "unrelated", "national_cuisine_not_furniture")
        if re.search(
            r"\b(?:программ\w*|приложени\w*|планировщик\w*|конструктор)\b.{0,50}\b(?:кухн\w*|кухонн\w*)\b"
            r"|\b(?:кухн\w*|кухонн\w*)\b.{0,50}\b(?:программ\w*|приложени\w*|планировщик\w*|конструктор)\b",
            text,
        ):
            return _result("irrelevant", "unrelated", "kitchen_design_software_not_furniture")
        if re.search(
            r"\b(?:купить|заказать|куплю|цена|стоимость)\b.{0,35}\b(?:смесител\w*|раковин\w*|мойк\w*)\b"
            r"|\b(?:смесител\w*|раковин\w*|мойк\w*)\b.{0,35}\b(?:купить|заказать|куплю|цена|стоимость)\b",
            text,
        ):
            return _result("irrelevant", "unrelated", "kitchen_fixture_not_furniture")
        if re.search(
            r"\b(?:купить|заказать|куплю|цена|стоимость)\b.{0,35}\b(?:холодильник\w*|вытяжк\w*|вытяжн\w*|вентилятор\w*|духовк\w*|варочн\w*\s+панел\w*|посудомоечн\w*|микроволновк\w*|плит\w*)\b"
            r"|\b(?:холодильник\w*|вытяжк\w*|вытяжн\w*|вентилятор\w*|духовк\w*|варочн\w*\s+панел\w*|посудомоечн\w*|микроволновк\w*|плит\w*)\b.{0,35}\b(?:купить|заказать|куплю|цена|стоимость)\b",
            text,
        ):
            return _result("irrelevant", "unrelated", "kitchen_appliance_purchase_not_furniture")

    # Multi-room lists and property-layout descriptions are not furniture demand.
    # Require either three distinct room groups or a property/position marker with
    # two groups; protect explicit furniture/product terms (e.g. kitchen sets).
    room_groups = (
        r"\bкухн\w*\b",
        r"\bспальн\w*\b",
        r"\b(?:гостин\w*|зал)\b",
        r"\bванн\w*\b",
        r"\b(?:сануз\w*|туалет\w*)\b",
        r"\b(?:прихож\w*|коридор\w*|холл\w*)\b",
        r"\bлоджи\w*\b",
        r"\bмансард\w*\b",
        r"\bстолов\w*\b",
        r"\bкладов\w*\b",
        r"\bкотельн\w*\b",
        r"\b(?:гараж\w*|бан\w*)\b",
    )
    room_count = sum(bool(re.search(pattern, text)) for pattern in room_groups)
    explicit_furniture_item = re.search(
        r"\b(?:мебел\w*|гарнитур\w*|столешниц\w*|стол(?:ешниц\w*|ик\w*|а|у|ом|е|ы|ов|ам|ами|ах)?|стул\w*|шкаф\w*|диван\w*|кресл\w*|кроват\w*|тумб\w*|комод\w*|полк\w*|фасад\w*|гардероб\w*|матрас\w*|кухонн\w+)\b",
        text,
    )
    property_layout_marker = re.search(
        r"\b(?:дом\w*|квартир\w*|помещен\w*|объект\w*|планиров\w*|слева|справа|внутри|одноэтажн\w*|каркасн\w*)\b",
        text,
    )
    kitchen_living_planning = (
        re.search(r"\bкухн\w*\b", text)
        and re.search(r"\bгостин\w*\b", text)
        and re.search(r"\b(?:отдел\w*|соедин\w*|объедин\w*|раздел\w*|зон\w*|перенос\w*|совмещ\w*|совмест\w*|планиров\w*|план\b|дизайн|интерьер|пространств\w*|вместе)\b", text)
    )
    kitchen_living_property_pair = (
        room_count == 2
        and re.search(r"\bкухн\w*\b", text)
        and re.search(r"\bгостин\w*\b", text)
        and re.search(r"\b(?:дом\w*|квартир\w*)\b", text)
        and not re.search(r"\b(?:внутри|слева|справа)\b", text)
    )
    multi_room_list = (
        room_count >= 4
        or (room_count >= 3 and property_layout_marker)
        or (room_count >= 3 and re.search(r"\b(?:ванн\w*|сануз\w*|туалет\w*|гараж\w*|бан\w*|котельн\w*)\b", text))
        or (room_count >= 2 and property_layout_marker and not kitchen_living_property_pair)
    )
    if not explicit_furniture_item and not kitchen_living_planning and multi_room_list:
        return _result("irrelevant", "unrelated", "multi_room_layout_or_property_query_not_furniture")

    # Desktop shortcuts are computer-use intent, even when the phrase also contains
    # the navigational word "сайт"; classify before generic navigation review.
    if re.search(r"\b(?:как\s+)?(?:сделать|создать)\b.*\bсайт\w*\b.*\bрабоч\w*\s+стол\w*\b|\b(?:вывести|выводить|добавить|закрепить|вынести|перенести)\b.*\bрабоч\w*\s+стол\w*\b.*\bсайт\w*\b|\bсайт\w*\b.*\bна\s+рабоч\w*\s+стол\w*\b|\b(?:озон|ozon)\b.*\bна\s+рабоч\w*\s+стол\w*\b", text):
        return _result("irrelevant", "unrelated", "computer_desktop_shortcut")
    if re.search(
        r"\bтелефон\w*\s+на\s+(?:кухонн\w*\s+)?стол\w*\b"
        r"|\bтелефон\w*\b.{0,30}\bлеж(?:ит|ал\w*)\b.{0,30}\b(?:кухонн\w*\s+)?стол\w*\b",
        text,
    ):
        return _result("irrelevant", "unrelated", "table_scene_or_sentence")

    # Wordstat noise: imperative/voice-assistant fragments and sentence snippets
    # that mention a table but do not express furniture demand.
    if re.search(
        r"\b(?:алиса|купи\s+стол\s+интернет|купи\s+стол\s+ru|компания\s+купи\s+стол|купи\s+мама\s+кухн)\b"
        r"|\b(?:ноутбук|принтер|телефон|микроволновк\w*|пк)\s+стоит\b.*\bстол\w*\b"
        r"|\b(?:стол\w*\s+стоит\s+\d+|стол\w*\s+где\s+стоит\s+компьютер|на\s+стол\w*\s+не\s+стоит\s+класть)\b"
        r"|\b(?:где\s+стол\s+был|ложк\w*\s+(?:лежит|на)\s+на?\s*стол\w*|спичк\w*\s+стоит\s+на\s+углу\s+стол\w*)\b"
        r"|\b(?:стоит\s+ли\s+(?:покупать|брать)\s+(?:микроволновк\w*|инверсионн\w*)|стоит\s+ли\s+ставить\s+пк\s+на\s+стол)\b",
        text,
    ):
        return _result("irrelevant", "unrelated", "table_scene_or_non_furniture_query")
    if re.search(
        r"\b(?:где\s+стоит\s+звук|стоит\s+на\s+столе?\s+по\s+немецки|по\s+английски\s+слова)\b",
        text,
    ):
        return _result("irrelevant", "unrelated", "language_or_grammar_exercise")

    # Keep short seasonal/aesthetic phrases in review, but let explicit
    # wallpaper, download, free, or computer-device signals classify as digital.
    strong_digital_marker = re.search(
        r"\b(?:бесплатн\w*|скачат\w*|скачать|загрузить|обо\w*|заставк\w*|фон\w*|картинк\w*|экран\w*|монитор\w*|4\s*[kк]|full\s*hd|1920\s*[xх×]\s*1080)\b"
        r"|\bна\s+(?:компьютер\w*|пк|ноутбук\w*)\b",
        text,
    )
    # A genitive computer modifier identifies the operating-system desktop UI:
    # "рабочий стол компьютера" differs from the physical desk "для компьютера".
    if re.search(r"\bрабоч\w*\s+стол\w*\s+компьютер\w*\b", text):
        return _result("irrelevant", "unrelated", "computer_desktop_ui")

    # Seasonal and phone-based desktop customization phrases are digital UI/wallpaper intent,
    # including reversed word order found in Wordstat.
    if re.search(
        r"\bрабоч\w*\s+стол\w*\b.*\b(?:нов\w*\s+год\w*|на\s+телефон\w*|на\s+смартфон\w*)\b"
        r"|\bкак\s+сделать\s+красив\w*\s+рабоч\w*\s+стол\w*\b",
        text,
    ):
        return _result("irrelevant", "unrelated", "computer_desktop_ui")
    if re.search(r"\bкрасив\w*\s+рабоч\w*\s+стол\w*\b", text) and not strong_digital_marker and not re.search(r"\bдля\s+(?:мастерской|кабинета|компьютера)\b", text):
        return _result("uncertain", "ambiguous", "possible_digital_desktop_manual_review", "review")

    # Resolve unmistakable operating-system/software intent before physical desk context.
    # This prevents phrases such as "удалённый рабочий стол для компьютера" from
    # being captured by the furniture rule for desks "для компьютера".
    software_desktop_patterns = (
        (r"\b(?:удал[её]нн\w*|remote)\s+(?:рабоч\w*\s+)?стол\w*\b|\b(?:rdp|mstsc|anydesk|teamviewer|vnc)\b", "remote_desktop_software"),
        (r"\b(?:виртуальн\w*|облачн\w*)\s+рабоч\w*\s+стол\w*\b|\bрабоч\w*\s+стол\w*\s+(?:виртуальн\w*|облачн\w*)\b", "virtual_desktop_software"),
        (r"\b(?:windows|виндовс|виндов|macos|linux|ubuntu|андроид\\w*|android\\w*|ios)\b.*\bрабоч\w*\s+стол\w*\b|\bрабоч\w*\s+стол\w*.*\b(?:windows|виндовс|macos|linux|ubuntu|android|андроид|ios)\b", "computer_desktop"),
        (r"\bрабоч\w*\s+стол\w*\b.*\bоперационн\w*\s+систем\w*\b|\bоперационн\w*\s+систем\w*\b.*\bрабоч\w*\s+стол\w*\b", "computer_desktop"),
        (r"\b(?:как\s+)?(?:изменить|поменять|сменить|уменьшить|увеличить|настроить|удалить|убрать|вернуть|открыть|переключить|создать|найти|восстановить)\b.*\bрабоч\w*\s+стол\w*\b|\b(?:пропал|исчез|завис|ошибка|не\s+работает|не\s+загружается)\b.*\bрабоч\w*\s+стол\w*\b", "computer_desktop_action_or_error"),
        (r"\b(?:второй|третий|нескольк\w*|другой|новый)\s+рабоч\w*\s+стол\w*\b|\b\d+\s+рабоч\w*\s+стол\w*\b", "virtual_desktop_software"),
        (r"\b(?:живой|анимированн\w*)\s+рабоч\w*\s+стол\w*\b", "desktop_wallpaper_context"),
        (r"\bрабоч\w*\s+стол\w*\b.*\b(?:ярлык\w*|знач\w*|иконк\w*|виджет\w*)\b|\b(?:ярлык\w*|знач\w*|иконк\w*|виджет\w*)\b.*\bрабоч\w*\s+стол\w*\b", "computer_desktop_ui"),
        (r"\b(?:обо\w*|заставк\w*|фон\w*|картинк\w*)\s+(?:рабоч\w*\s+)?стол\w*\b", "desktop_wallpaper_context"),
        (r"\b(?:качество|размер)\s+(?:обо\w*|заставк\w*|картинк\w*)\b.*\bрабоч\w*\s+стол\w*\b", "desktop_wallpaper_context"),
    )
    for pattern, reason in software_desktop_patterns:
        if re.search(pattern, text):
            return _result("irrelevant", "unrelated", reason)

    # Wordstat contains many short interface commands and desktop-object queries
    # without explicit OS names (files, folders, apps, shortcuts, hotkeys, etc.).
    # These are digital desktop intent, not physical desk demand. Keep this rule
    # narrow to UI nouns/actions so physical computer desks remain eligible.
    desktop_ui_object = re.search(
        r"\bрабоч\w*\s+стол\w*\b.{0,80}\b(?:мой\s+компьютер|файл\w*|папк\w*|документ\w*|иконк\w*|значк\w*|ярлык\w*|виджет\w*|приложен\w*|программ\w*|браузер\w*|корзин\w*|клавиш\w*|кнопк\w*|скриншот\w*|запис\w*|снимок\w*|диспетчер\w*|вкладк\w*|сочетан\w*|разрешен\w*|тем\w*|систем\w*|панел\w*\s+задач\w*|сервер\w*|загрузк\w*|яндекс\w*|гугл\w*|google|steam|стим|windows|винд\w*|linux|ubuntu|macos|андроид\w*|android\w*|ios)\b"
        r"|\b(?:мой\s+компьютер|файл\w*|папк\w*|документ\w*|иконк\w*|значк\w*|ярлык\w*|виджет\w*|приложен\w*|программ\w*|браузер\w*|корзин\w*|клавиш\w*|кнопк\w*|скриншот\w*|запис\w*|снимок\w*|диспетчер\w*|вкладк\w*|сочетан\w*|разрешен\w*|тем\w*|систем\w*|панел\w*\s+задач\w*|сервер\w*|загрузк\w*|яндекс\w*|гугл\w*|google|steam|стим|windows|винд\w*|linux|ubuntu|macos|андроид\w*|android\w*|ios)\b.{0,80}\bрабоч\w*\s+стол\w*\b",
        text,
    )
    desktop_ui_action = re.search(
        r"\b(?:удали\w*|откро\w*|открыва\w*|закро\w*|включи\w*|выключи\w*|скро\w*|переключ\w*|отправ\w*|скопир\w*|подключ\w*|запусти\w*|сохрани\w*|появля\w*|пропал\w*|исчез\w*|вылета\w*|измен\w*|настро\w*|добав\w*|перенес\w*|верни\w*|восстанов\w*|отображ\w*|блокиров\w*|запуск\w*|перезагруз\w*|доступ\w*|вход\w*|выход\w*)\b.{0,80}\bрабоч\w*\s+стол\w*\b"
        r"|\bрабоч\w*\s+стол\w*\b.{0,80}\b(?:удали\w*|откро\w*|открыва\w*|закро\w*|включи\w*|выключи\w*|скро\w*|переключ\w*|отправ\w*|скопир\w*|подключ\w*|запусти\w*|сохрани\w*|появля\w*|пропал\w*|исчез\w*|вылета\w*|измен\w*|настро\w*|добав\w*|перенес\w*|верни\w*|восстанов\w*|отображ\w*|блокиров\w*|запуск\w*|перезагруз\w*|доступ\w*|вход\w*|выход\w*)\b",
        text,
    )
    if re.search(r"\bрабоч\w*\s+стол\w*\b.*\bна\s+пк\b.*\b(?:4\s*[kк]|разрешен\w*|экран\w*)\b", text):
        return _result("irrelevant", "unrelated", "desktop_screen_resolution")
    if re.search(
        r"\bфотообо\w*\b.*\b(?:рабоч\w*\s+стол\w*|компьютерн\w*\s+стол\w*)\b"
        r"|\b(?:рабоч\w*\s+стол\w*|компьютерн\w*\s+стол\w*)\b.*\bфотообо\w*\b",
        text,
    ):
        return _result("irrelevant", "unrelated", "desktop_wallpaper_context")
    if desktop_ui_object or desktop_ui_action:
        return _result("irrelevant", "unrelated", "computer_desktop_ui")

    # Explicit image/nature assets placed on a computer desktop are digital intent.
    # Resolve these before the quality-only review rule, which otherwise captures
    # phrases such as "природа на рабочий стол хорошего качества".
    if re.search(
        r"\b(?:природ\w*|фото\w*|фотографи\w*|картинк\w*|обо\w*|заставк\w*)\b.*\b(?:на|для)\s+рабоч\w*\s+стол\w*"
        r"|\b(?:на|для)\s+рабоч\w*\s+стол\w*.*\b(?:природ\w*|фото\w*|фотографи\w*|картинк\w*|обо\w*|заставк\w*)\b",
        text,
    ):
        return _result("irrelevant", "unrelated", "desktop_wallpaper_context")

    # Plural "quality work desks" is a furniture-product query, not a
    # quality-of-computer-desktop ambiguity.
    if re.search(r"\bкачественн\w+\s+рабоч\w+\s+стол\w*\b", text):
        return _result("relevant", "commercial_research", "work_desk_product_quality_context")

    # A bare PC/laptop modifier does not distinguish a physical desk from a
    # computer-desktop query; send it to review instead of forcing either class.
    if re.search(r"\bрабоч\w*\s+стол\w*\s+(?:пк|ноутбук\w*)\b", text) and not strong_digital_marker:
        return _result("uncertain", "ambiguous", "computer_desk_or_desktop_manual_review", "review")

    # Quality-only phrases do not establish furniture purchase intent.
    # Keep them in review unless a material, dimension, price or purchase signal exists.
    if re.search(r"\bрабоч\w*\s+стол\w*\b.*\b(?:хорош\w*|высок\w*)\s+качеств\w*\b|\bкачеств\w*\s+рабоч\w*\s+стол\w*\b", text) and not strong_digital_marker and not re.search(r"\b(?:зим\w*|новогодн\w*|осенн\w*|весенн\w*|летн\w*|анимированн\w*)\b", text) and not re.search(r"\b(?:купить|заказать|цен\w*|размер\w*|габарит\w*|дерев\w*|металл\w*|массив|мдф|фанер\w*)\b", text) and not re.search(r"\b(?:в\s+)?(?:хорошем|высоком)\s+качеств\w*\b", text):
        return _result("uncertain", "ambiguous", "work_desk_quality_context_manual_review", "review")

    # A wallpaper phrase attached to a physical-use location is still a digital asset query.
    # Check this before the workshop/office context so "... рабочий стол с обоями ..."
    # cannot be mistaken for a furniture product.
    if re.search(r"\bрабоч\w*\s+стол\w*\b.*\b(?:обо\w*|заставк\w*|фон\w*|картинк\w*)\b", text):
        return _result("irrelevant", "unrelated", "desktop_wallpaper_context")

    # Explicit physical-use locations override generic desktop verbs/adjectives.
    # Wallpaper/screen markers are still checked first and remain digital intent.
    explicit_furniture_context = re.search(
        r"\bрабоч\w*\s+стол\w*\b.*\b(?:для\s+(?:мастерской|кабинета|компьютера)|в\s+(?:мастерской|кабинете|офисе)|на\s+производств\w*)\b"
        r"|\b(?:установить|поставить|купить|заказать)\s+рабоч\w*\s+стол\w*\b.*\b(?:мастерской|кабинет|офис|производств)\w*\b",
        text,
    )
    if explicit_furniture_context and not strong_digital_marker and not re.search(r"\b(?:обо\w*|заставк\w*|фон\w*|картинк\w*|экран\w*|монитор\w*|разрешени\w*|4k|full\s*hd)\b", text):
        intent = "transactional" if any(term in text for term in TRANSACTIONAL) else "ambiguous"
        return _result("relevant", intent, "work_desk_physical_use_context")

    # Strong digital-desktop signals must win before the broad "рабочий стол"
    # furniture signal. Keep kitchen wallpaper/interior queries out of this rule.
    digital_desktop_patterns = (
        (r"\b(?:рабоч\w*\s+стол\w*|стол\w*)\b.*\b(?:телефон\w*|смартфон\w*|айфон\w*|iphone|android|андроид|самсунг\w*)\b|\b(?:телефон\w*|смартфон\w*|айфон\w*|iphone|android|андроид|самсунг\w*)\b.*\bрабоч\w*\s+стол\w*\b", "mobile_device_desktop"),
        (r"\bрабоч\w*\s+стол\w*\s+(?:больше|шире|меньше)\s+экран\w*\b|\b(?:рабоч\w*\s+)?стол\w*\s+(?:1920\s*[xх×]\s*1080|4\s*[kк]|hd|full\s*hd)\b", "desktop_screen_resolution"),
        (r"\b(?:снег|врем\w*|hd)\b.*\b(?:на\s+)?рабоч\w*\s+стол\w*\b", "desktop_wallpaper_or_widget_content"),
        (r"\b(?:фото|фотографи\w*|картинк\w*|обо\w*|заставк\w*|аниме|девушк\w*|природ\w*|осен\w*|зим\w*|нов\w*\s+год\w*|игр\w*|видео|музык\w*|час\w*|календар\w*|погод\w*|почт\w*|браузер\w*|папк\w*|ссылк\w*|иконк\w*|ярлык\w*|корзин\w*|задач\w*)\b.*\b(?:на\s+)?рабоч\w*\s+стол\w*\b", "desktop_wallpaper_or_widget_content"),
        (r"\b(?:на|для)\s+рабоч\w*\s+стол\w*.*\b(?:обо\w*|заставк\w*|фон\w*|картинк\w*|экран\w*|монитор\w*|разрешени\w*|4\s*[kк]|full\s*hd|1920\s*[xх×]\s*1080|тем\w*)\b", "desktop_wallpaper_context"),
        (r"\b(?:обо\w*|заставк\w*|фон\w*|картинк\w*|экран\w*|монитор\w*|разрешени\w*|4k|full\s*hd)\b.*\b(?:на|для)\s+рабоч\w*\s+стол\w*\b", "desktop_wallpaper_context"),
        (r"\b(?:бесплатн\w*|скачат\w*|скачать|загрузить)\b.*\bрабоч\w*\s+стол\w*\b", "desktop_action_context"),
        (r"\bрабоч\w*\s+стол\w*\b.*\b(?:бесплатн\w*|скачат\w*|скачать|загрузить)\b", "desktop_action_context"),
        (r"\b(?:зим\w*|новогодн\w*|осенн\w*|весенн\w*|летн\w*|анимированн\w*)\b.*\b(?:на\s+)?рабоч\w*\s+стол\w*\b", "desktop_wallpaper_context"),
        (r"\b(?:на\s+)?рабоч\w*\s+стол\w*\b.*\b(?:зимн\w*|новогодн\w*|осенн\w*|весенн\w*|летн\w*|красив\w*|анимированн\w*)\b", "desktop_wallpaper_context"),
        (r"\b(?:как\s+)?(?:вывести|добавить|установить|поставить|закрепить|перенести|сохранить|создать|вынести|вернуть|открыть|переключить|удалить)\b.*\b(?:на\s+)?рабоч\w*\s+стол\w*\b", "desktop_action_context"),
        (r"\b(?:рабоч\w*\s+стол\w*|стол)\b.*\b(?:обо\w*|заставк\w*|картинк\w*|фон\w*)\b", "desktop_wallpaper_context"),
    )
    for pattern, rule in digital_desktop_patterns:
        if re.search(pattern, text):
            return _result("irrelevant", "unrelated", rule)

    # Food, serving and event meanings of "стол" are not furniture intent.
    food_context_patterns = (
        r"\b(?:праздничн\w*|фуршетн\w*|банкетн\w*|сервировочн\w*)\s+стол\w*\b",
        r"\b(?:стол\w*|на\s+стол\w*)\b.*\b(?:фуршет\w*|банкет\w*|закуск\w*|салат\w*|блюд\w*|угощени\w*|сервировк\w*|накрыт\w*)\b",
        r"\b(?:фуршет\w*|банкет\w*|закуск\w*|салат\w*|блюд\w*|угощени\w*|сервировк\w*|накрыт\w*)\b.*\bстол\w*\b",
        r"\b(?:что\s+приготовить|меню|рецепт\w*|готовим)\b.*\b(?:стол\w*|кухн\w*)\b",
        r"\b(?:стол\w*|кухн\w*)\b.*\b(?:рецепт\w*|приготовить|меню|готовим)\b",
        r"\b(?:вкусн\w*|еда|еду|пища|кулинарн\w*)\b.*\bстол\w*\b",
    )
    for pattern in food_context_patterns:
        if re.search(pattern, text):
            return _result("irrelevant", "unrelated", "food_or_table_setting_context")

    # A downloaded photo/song is a media asset, not a furniture product query.
    if re.search(r"\b(?:скачат\w*|скачать|загрузить)\b.*\b(?:фото|картинк\w*|песн\w*|музык\w*)\b", text):
        return _result("irrelevant", "unrelated", "downloaded_media_content")
    if re.search(r"\b(?:песн\w*|музык\w*|мелоди\w*|цитат\w*|стих\w*|книг\w*|рыцар\w*)\b", text):
        return _result("irrelevant", "unrelated", "media_or_historical_content")

    billiard_table = re.search(r"\bбильярд\w*\b.*\bстол\w*\b|\bстол\w*\b.*\bбильярд\w*\b", text)
    specialized_table = re.search(
        r"\b(?:теннис\w*|массажн\w*|маникюрн\w*|сварочн\w*|лабораторн\w*|медицинск\w*|операционн\w*)\b.*\bстол\w*\b"
        r"|\bстол\w*\b.*\b(?:теннис\w*|массажн\w*|маникюрн\w*|сварочн\w*|лабораторн\w*|медицинск\w*|операционн\w*)\b",
        text,
    )
    for pattern, rule in IRRELEVANT_PATTERNS:
        if (specialized_table or billiard_table) and rule in ("medical_diet_table", "numbered_noise"):
            continue
        # A table supplied to a restaurant is commercial furniture, not a
        # restaurant/food-content query.
        if rule == "restaurant_or_hospitality_not_furniture" and re.search(
            r"\b(?:стол\w*|мебел\w*)\b.*\bдля\s+(?:ресторан\w*|кафе|отел\w*)\b",
            text,
        ):
            continue
        if re.search(pattern, text):
            return _result("irrelevant", "adult_or_unsafe" if rule == "adult_content" else "unrelated", rule)
    if specialized_table:
        equipment_intent = (
            "transactional" if any(term in text for term in ("купить", "куплю", "заказать", "заказ", "доставка"))
            else "informational" if any(term in text for term in ("размер", "габарит", "высот", "чертеж", "своими руками", "как сделать", "фото"))
            else "commercial_research"
        )
        return _result("relevant", equipment_intent, "specialized_table_equipment", "equipment")
    if re.search(r"\b(?:купить|куплю|продать|продажа|арендовать|снять|сдавать|сдать|аренда)\s+(?:(?:однокомнатн\w*|двухкомнатн\w*|трехкомнатн\w*|[1-9]\s*(?:[-хx]\s*)?комнатн\w*|элитн\w*|новую|вторичк\w*)\s+)?(?:квартир\w*|дом\w*|недвижим\w*)\b|\bквартир\w*\b.*\b(?:с\s+(?:ремонт\w*|мебел\w*)|без\s+мебел\w*)\b|\bремонт\w*\s+квартир\w*\b", text):
        return _result("irrelevant", "unrelated", "real_estate_query_not_furniture")
    if re.search(r"\b(?:вывоз\w*|вывезт\w*|утилизац\w*|выброс\w*)\b", text) and re.search(r"\bмебел\w*\b", text):
        return _result("relevant", "commercial_research", "furniture_removal_service", "service")
    # Cleaning appliances and detergents are adjacent products, not furniture.
    if re.search(r"\b(?:пылесос\w*|моющ\w*|средств\w*|пятновыводител\w*|хими\w*)\b", text) and re.search(r"\b(?:мягк\w*\s+мебел\w*|мебел\w*|диван\w*|обивк\w*)\b", text):
        return _result("irrelevant", "unrelated", "cleaning_appliance_or_product_not_furniture")
    # Marketplace searches for furniture manufacturing seek a custom service, not ready-made goods.
    if re.search(r"\b(?:авито|озон|ozon|wildberries|wb)\b", text) and re.search(r"\b(?:изготовлен\w*|производств\w*|сделать\s+на\s+заказ|сборк\w*|сборщик\w*)\b", text) and re.search(r"\bмебел\w*\b", text):
        return _result("relevant", "commercial_research", "marketplace_furniture_making_service", "service")
    # Upholstery cleaning, repair and restoration are service intent; preserve for review.
    if re.search(r"\b(?:чистк\w*|химчистк\w*|ремонт\w*|перетяжк\w*|реставрац\w*)\s+(?:(?:мягк|кухонн|офисн|корпусн|деревянн)\w*\s+)?(?:мебел\w*|диван\w*|кресл\w*|матрас\w*)\b|\b(?:мебел\w*|диван\w*|кресл\w*|матрас\w*)\s+(?:ремонт\w*|чистк\w*|химчистк\w*|перетяжк\w*|реставрац\w*)\b|\bчистк\w*\s+ковр\w*\s+и\s+мягк\w*\s+мебел\w*\b", text):
        return _result("relevant", "commercial_research", "upholstery_service", "service")

    for pattern, rule in BRAND_PATTERNS:
        if re.search(pattern, text):
            return _result("relevant", "navigational", rule, "brand")
    # "Дом мебели" is also used as the proper name of a furniture retail center;
    # catalog/site/store-navigation queries target that destination, not generic furniture.
    if (
        re.search(r"\bдом\s+мебел\w*\b", text)
        and (re.search(r"\b(?:каталог\w*|сайт\w*|официальн\w*|адреса\s+магазин\w*|фото\s+и\s+цен\w*|магазин\w*|интернет\s+магазин|цен\w*|отзыв\w*)\b", text) or re.search(r"\bдом\s+мебели\s+(?:г\.?\s*)?москв\w*\b", text))
        and not re.search(r"\b(?:диван\w*|шкаф\w*|кроват\w*|кухн\w*|кухонн\w*|стол\w*|кресл\w*|комод\w*|тумб\w*|гарнитур\w*|мягк\w*\s+мебел\w*|корпусн\w*\s+мебел\w*|офисн\w*\s+мебел\w*)\b", text)
    ):
        return _result("relevant", "navigational", "brand_furniture_retail_center", "brand")
    if re.search(r"\bновогодн\w*\s+рабоч\w*\s+стол\w*\b", text):
        return _result("uncertain", "ambiguous", "seasonal_work_desk_manual_review", "review")
    # A store-like phrase can still express clear furniture product demand.
    if (
        re.search(r"\b(?:дом\s+мебели|дом\s+кухни)\b", text)
        and re.search(r"\b(?:шкаф\w*|диван\w*|кроват\w*|кухн\w*|кухон\w*|стол\w*|кресл\w*|комод\w*|тумб\w*|гарнитур\w*|(?:недорог\w*|мягк\w*|корпусн\w*|офисн\w*)\s+мебел\w*)\b", text)
        and re.search(r"\b(?:купить|куплю|заказать|заказ|цена|цен\w*|стоимост\w*|недорог\w*|каталог|фото|ассортимент|мягк\w*|кухонн\w*|углов\w*|обеденн\w*)\b", text)
    ):
        intent = "transactional" if re.search(r"\b(?:купить|куплю|заказать|заказ)\b", text) else "commercial_research"
        return _result("relevant", intent, "furniture_retailer_product_query")
    if re.search(r"\b(?:дом\s+мебели|дом\s+столов|дом\s+кухни)\b", text):
        return _result("uncertain", "ambiguous", "possible_company_or_store", "review")
    if re.search(r"\bкрасив\w*\s+рабоч\w*\s+стол\w*\b", text):
        return _result("uncertain", "ambiguous", "possible_digital_desktop_manual_review", "review")
    # Avito bargain/second-hand searches target low-cost classified listings,
    # not the intended customer segment. This narrow exclusion must precede
    # marketplace and explicit-purchase positives; ordinary product searches
    # on marketplaces remain eligible for separate evaluation.
    if (
        re.search(r"\bавито\b", text)
        and re.search(r"\b(?:хорошем\s+состояни\w*|в\s+хорошем\s+состояни\w*)\b", text)
        and re.search(r"\b(?:мебел\w*|кухн\w*|диван\w*|шкаф\w*|стол\w*|кресл\w*|кроват\w*|комод\w*|тумб\w*|стул\w*|матрас\w*)\b", text)
    ):
        return _result("irrelevant", "unrelated", "used_or_budget_marketplace_not_target_audience")
    if (
        re.search(r"\bавито\b", text)
        and re.search(r"\b(?:б\s*/?\s*у|бу|недорог\w*|дешев\w*)\b", text)
        and re.search(r"\b(?:мебел\w*|кухн\w*|диван\w*|шкаф\w*|стол\w*|кресл\w*|кроват\w*|комод\w*|тумб\w*|стул\w*|матрас\w*)\b", text)
    ):
        return _result("irrelevant", "unrelated", "used_or_budget_marketplace_not_target_audience")

    # Explicit free/giveaway Avito listings are not purchase demand for the furniture business.
    if re.search(r"(?=.*\bавито\b)(?=.*\b(?:бесплатн\w*|даром|в\s+дар|отдам\w*|отда\w*)\b)(?=.*\b(?:мебел\w*|кухн\w*|диван\w*|шкаф\w*|стол\w*|кресл\w*|кроват\w*|комод\w*|тумб\w*|стул\w*)\b)", text):
        return _result("irrelevant", "unrelated", "free_or_giveaway_marketplace_listing_not_target_audience")

    # Marketplace modifiers do not erase clear furniture product demand.
    if re.search(r"\b(?:авито|озон|ozon|wildberries|wb|яндекс\s+маркет)\b", text) and re.search(
        r"\b(?:столешниц\w*|(?<!рабочий )стол\w*|шкаф\w*|диван\w*|мягк\w*\s+мебел\w*|стул\w*|кресл\w*|кроват\w*|тумб\w*|комод\w*|матрас\w*|гарнитур\w*|кухонн\w+\s+стол\w*|кухн\w*\s+(?:углов\w*|купить|заказать|б\/?у|москва|спб|петербург)|углов\w*\s+кухн\w*|(?:купить|куплю|заказать|продать|продажа)\s+(?:мебел\w*|кухн\w*)(?!\s+на\s+кухн))\b",
        text,
    ):
        intent = "transactional" if re.search(r"\b(?:купить|куплю|заказать|заказ|продать|продажа)\b", text) else "commercial_research"
        return _result("relevant", intent, "marketplace_furniture_product_query")
    # Explicit purchase verbs plus a furniture category remain commercial even when
    # address/store/navigation modifiers are also present.
    if (
        re.search(r"\b(?:купить|куплю|заказать|заказ)\b", text)
        and re.search(
            r"\b(?:мебел\w*|кухн\w*|диван\w*|шкаф\w*|стол\w*|кресл\w*|кроват\w*|комод\w*|тумб\w*|стул\w*)\b",
            text,
        )
        and not (
            re.search(r"\bна\s+кухн\w*\b", text)
            and not re.search(r"\b(?:мебел\w*|диван\w*|шкаф\w*|стол\w*|кресл\w*|кроват\w*|комод\w*|тумб\w*|стул\w*)\b", text)
        )
    ):
        intent = "transactional"
        return _result("relevant", intent, "explicit_furniture_purchase_query")

    # A singular imperative purchase phrase is not the named «Купи Кухни» brand.
    # With an official-site modifier it expresses product purchase intent.
    if (
        re.search(r"\bкупи\s+(?:кухн\w*|стол\w*)\b", text)
        and re.search(r"\b(?:официальн\w*|сайт)\b", text)
    ):
        return _result("relevant", "transactional", "explicit_furniture_purchase_query")

    # A singular imperative «купи кухню» plus a phone modifier is a product request,
    # not the named «Купи Кухни» entity.
    if re.search(r"\bкупи\s+кухн\w*\b", text) and re.search(r"\bтелефон\w*\b", text):
        return _result("relevant", "transactional", "explicit_furniture_purchase_query")

    # A product-specific catalogue/price query is commercial research,
    # not generic brand navigation. Keep bare "official site" searches in review.
    specific_furniture_category = re.search(
        r"\b(?:диван\w*|шкаф\w*|кроват\w*|кресл\w*|стул\w*|комод\w*|тумб\w*|матрас\w*|столешниц\w*|обеденн\w*\s+стол\w*|письменн\w*\s+стол\w*|компьютерн\w*\s+стол\w*|кухонн\w*\s+гарнитур\w*|кухн\w*|белорусск\w*\s+мебел\w*|детск\w*\s+мебел\w*|мебел\w*\s+трансформер\w*|трансформер\w*\s+мебел\w*|мебел\w*.*ванн\w*)\b",
        text,
    )
    category_commercial_signal = re.search(
        r"\b(?:каталог\w*|цен\w*|стоимост\w*|купить|куплю|заказать|заказ|размер\w*|модел\w*|производител\w*|отзыв\w*|фото|адрес\w*|магазин\w*|фабрик\w*)\b",
        text,
    )
    if (
        specific_furniture_category
        and category_commercial_signal
        and not re.search(r"\bфото\s+кухн\w*\s+телефон\w*\b", text)
        and not re.search(r"\bгде\s+снимали\b", text)
    ):
        intent = "transactional" if re.search(r"\b(?:купить|куплю|заказать|заказ)\b", text) else "commercial_research"
        return _result("relevant", intent, "furniture_category_catalog_research_query")

    # Price-led furniture searches remain commercial unless the marketplace rule above
    # has explicitly identified second-hand/bargain listings as outside the target audience.
    if (
        re.search(r"\bмебел\w*\b", text)
        and re.search(r"\b(?:недорог\w*|дешев\w*)\b", text)
        and re.search(r"\b(?:сайт|адрес\w*|магазин\w*)\b", text)
    ):
        return _result("relevant", "commercial_research", "generic_furniture_price_research")
    # Generic furniture assortment/catalog searches are commercial research.
    # Brand/entity navigation has already been resolved above, so bare category/catalog
    # phrases must not be sent to generic navigation review.
    if (
        re.search(r"\b(?:мебел\w*|кухн\w*|мягк\w*\s+мебел\w*|мебел\w*\s+для\s+ванн\w*|стол\w*|шкаф\w*|диван\w*|гарнитур\w*)\b", text)
        and re.search(r"\b(?:каталог\w*|цен\w*|стоимост\w*|ассортимент\w*|распродаж\w*|модел\w*|производител\w*)\b", text)
    ):
        return _result("relevant", "commercial_research", "generic_furniture_catalog_research")
    # A site query for a specific furniture product category is commercial research,
    # unlike a bare search for a generic furniture-store website.
    if (
        re.search(r"\b(?:сайт|интернет\s+магазин|официальн\w*)\b", text)
        and re.search(
            r"\b(?:рабоч\w*\s+стол\w*|письменн\w*\s+стол\w*|компьютерн\w*\s+стол\w*|"
            r"обеден\w*\s+стол\w*|стол\w*\s+обеден\w*|кухонн\w*\s+стол\w*|"
            r"столешниц\w*|стол\w*\s+стоя|стол\w*\s+письменн\w*|углов\w*\s+кухон\w*|"
            r"мягк\w*\s+мебел\w*|мебел\w*\s+мягк\w*|белорусск\w*\s+мебел\w*|"
            r"мебел\w*\s+из\s+белорус\w*|кухн\w*\s+белорус\w*|диван\w*|мебел\w*\s+трансформер\w*)\b",
            text,
        )
    ):
        return _result("relevant", "commercial_research", "furniture_category_site_research")
    # Kitchen photo-site searches are useful furniture inspiration/catalog content.
    if (
        re.search(r"\b(?:сайт|интернет\s+магазин|официальн\w*)\b", text)
        and re.search(r"\b(?:кухн\w*|кухон\w*)\b", text)
        and re.search(r"\b(?:фото|картинк\w*|москв\w*|мебел\w*|фабрик\w*|белорус\w*|адрес\w*|трансформер\w*)\b", text)
    ):
        return _result("relevant", "commercial_research", "furniture_category_site_research")
    if any(re.search(pattern, text) for pattern in NAVIGATIONAL_PATTERNS):
        return _result("uncertain", "navigational", "navigation_query_manual_review", "review")

    if any(term in text for term in TRANSACTIONAL):
        intent = "transactional"
    elif any(term in text for term in COMMERCIAL_RESEARCH):
        intent = "commercial_research"
    elif any(term in text for term in ("как сделать", "своими руками", "что такое", "как выбрать", "сколько", "почему")):
        intent = "informational"
    else:
        intent = "ambiguous"

    if re.search(r"\b(?:скачат\w*|скачать|загрузить)\b.*\bрабоч\w*\s+стол\w*\b", text):
        return _result("irrelevant", "unrelated", "desktop_download_content")
    if re.search(r"\bрабоч\w*\s+стол\w*\b", text):
        return _result("relevant", intent, "work_desk_product")
    if re.search(r"\b(?:какую|какая|какой|какие)\s+кухн\w*\s+(?:лучше|выбрат\w*|купит\w*)\b", text):
        return _result("relevant", "informational" if intent == "ambiguous" else intent, "kitchen_selection_research")
    # Catch common kitchen/living-room planning formulations and spelling variants
    # (отделённая/отделенная, совмещённые/совмещенные) before the generic review fallback.
    if (
        re.search(r"\bкухн\w*.*\bгостин\w*|\bгостин\w*.*\bкухн\w*", text)
        and re.search(r"\b(?:отдел\w*|соедин\w*|объедин\w*|раздел\w*|зон\w*|перенос\w*|совмещ\w*|совмест\w*|планиров\w*|план\b|дизайн|интерьер|пространств\w*|вместе)\b", text)
    ):
        return _result("relevant", "informational" if intent == "ambiguous" else intent, "kitchen_living_space_furniture_context")
    # Product/design signals in mixed kitchen-living queries are useful furniture intent.
    if (
        re.search(r"\bкухн\w*.*\bгостин\w*|\bгостин\w*.*\bкухн\w*", text)
        and re.search(r"\b(?:светл\w*|коричнев\w*|бежев\w*|просторн\w*|прованс\w*|реальн\w*|окн\w*|2\s+в\s+1|этаж\w*|доме|квартире|пол\w*|потол\w*|ниша|часть|центр\w*|над|переход\w*|смежн\w*|студи\w*|перегородк\w*|стен\w*|тип\w*|сочетан\w*|называется|скрыт\w*)\b", text)
    ):
        return _result("relevant", "informational" if intent == "ambiguous" else intent, "kitchen_living_space_furniture_context")
    if re.search(r"\bстол\s+трансформер\b", text):
        return _result("relevant", "commercial_research", "table_product_type")
    if re.search(r"\b(?:сколько\s+(?:будет\s+)?(?:примерно\s+)?сто\w*|стол\w*\s+который\s+мало\s+стоит)\b", text):
        return _result("relevant", "commercial_research", "table_price_research")
    if re.search(r"\b(?:стол\s+трансформер|углов\w*\s+(?:кухн\w*|кухон\w*|кухонь)|(?:кухн\w*|кухон\w*|кухонь).*углов\w*)\b", text) and re.search(r"\b(?:тип\w*|модел\w*|верх|много|продаж\w*|нестандарт\w*|мал\w*|итальянск\w*|черен)\b", text):
        return _result("relevant", "informational", "kitchen_or_table_product_research")
    # Sentence fragments describing objects/people around a table are not furniture demand.
    if re.search(
        r"\b(?:чего\s+стоишь\s+накрывай|стой\s+кот\s+стол|девушк\w*\s+на\s+стол\w*.*парень\s+стоит|женщин\w*\s+на\s+стол\w*.*мужчин\w*\s+стоит|"
        r"вилк\w*\s+на\s+стол\w*.*стакан\s+стоит|ложк\w*\s+на\s+стол\w*.*тарелк\w*\s+стоит|птиц\w*\s+на\s+стол\w*.*сидит|"
        r"стоит\s+коньяк.*свеч\w*.*стол\w*|на\s+гладк\w*.*стол\w*.*стоит|на\s+террас\w*\s+стоит\s+стол|"
        r"около\s+стен\w*\s+стоит\s+стол|стол\s+где\s+стоит\s+икон\w*|не\s+стой\s+столбом|не\s+стоит\s+подходить\s+к\s+чужим\s+стол\w*)\b",
        text,
    ):
        return _result("irrelevant", "unrelated", "table_scene_or_sentence")

    # Additional real Wordstat kitchen-layout and finish/material signals.
    if (
        re.search(r"\b(?:кухн\w*|кухон\w*|кухонь)\b.*\b(?:гостин\w*|зал\w*)\b|\b(?:гостин\w*|зал\w*).*\b(?:кухн\w*|кухон\w*|кухонь)\b", text)
        and re.search(r"\b(?:описан\w*|газов\w*|выходящ\w*|выход\w*|выходящ\w*|выше|ниже|подвесн\w*|элемент\w*|вместо|изолир\w*|перенест\w*|пристройк\w*|передел\w*|на\s+2\s+сторон\w*|на\s+две\s+сторон\w*|двумя\s+двер\w*|беже\w*|мал\w*|бревенчат\w*|нестандартн\w*|итальянск\w*|кофейн\w*|сторон\w*|этаж\w*|лестниц\w*)\b", text)
    ):
        return _result("relevant", "informational" if intent == "ambiguous" else intent, "kitchen_living_space_furniture_context")
    if re.search(r"\b(?:кухн\w*|кухон\w*|кухонь)\b", text) and re.search(r"\b(?:беже\w*|мал\w*|нестандартн\w*|итальянск\w*|черен)\b", text):
        return _result("relevant", "informational", "kitchen_design_or_commercial_context")
    if re.search(r"\bстол\w*\s+из\s+керамогранит\w*\b|\bстол\w*\s+трансформер\b", text):
        return _result("relevant", "commercial_research", "table_product_type")
    # Past-tense purchase stories and voice fragments are not active product intent.
    if re.search(
        r"\b(?:купил\w*\s+\d+\s+стол\w*|купил\w*\s+\d+\s+стол\w*\s+и|для\s+ремонт\w*\s+кухн\w*\s+купил\w*|"
        r"кухн\w*\s+на\s+район\w*\s+купил\w*|купи\s+(?:мама|жен\w*|легко)\s+(?:кухн\w*|стол\w*)|"
        r"купи\s+кухн\w*\s+ру|петербург\s+кухн\w*\s+купи|открой\s+кухн\w*.*гостин\w*|"
        r"поставить\s+на\s+купленн\w*\s+стол|стой\s+кот\s+стол\w*|"
        r"стол\s+богат\w*\s+стоит|стоит\s+посреди\s+комнат\w*\s+стол|стоит\s+сбоку\s+стол\w*|"
        r"где\s+вода\s+стоит\s+столом|стол\s+неровно\s+стоит|если\s+стол\s+стоит\s+в\s+направлени\w*|"
        r"на\s+столе\s+моем\s+стоит|стоим\s+с\s+бобром\s+за\s+столом)\b",
        text,
    ):
        return _result("irrelevant", "unrelated", "table_scene_or_non_product_query")

    if re.search(r"\b(?:между\s+кухн\w*\s+и\s+гостин\w*|кухн\w*.*(?:объединенн\w*|совмещенн\w*|соединенн\w*|отделенн\w*|рядом\s+с|через|плюс|студи\w*)\s+(?:с\s+)?гостин\w*|кухн\w*\s+и\s+гостин\w*\s+вместе|гостин\w*.*(?:напротив|рядом\s+с)\s+кухн\w*|(?:разделить|отделить|объединени\w*|разделени\w*|зонировани\w*|расположить)\s+кухн\w*.*гостин\w*|кухн\w*.*гостин\w*.*(?:планировк\w*|план\b|дизайн|интерьер))\b", text):
        return _result("relevant", "informational" if intent == "ambiguous" else intent, "kitchen_living_space_furniture_context")
    if re.search(r"\bкухн\w*\s+гостин\w*(?:\s+спальн\w*)?\b|\bкухн\w*\s+столов\w*\s+гостин\w*\b|\bкухн\w*\s+совмещенн\w*\s+с\s+гостин\w*\b", text):
        return _result("relevant", intent, "kitchen_living_space_furniture_context")
    if re.search(
        r"\b(?:стил\w*|пример\w*|образц\w*|видео|описан\w*|обзор\w*|конструктор\w*|конструкц\w*|оформлен\w*)\b.*\b(?:углов\w*.*(?:кухн\w*|кухон\w*|кухонь)|(?:кухн\w*|кухон\w*|кухонь).*углов\w*)\b"
        r"|\b(?:углов\w*.*(?:кухн\w*|кухон\w*|кухонь)|(?:кухн\w*|кухон\w*|кухонь).*углов\w*)\b.*\b(?:стил\w*|пример\w*|образц\w*|видео|описан\w*|обзор\w*|конструктор\w*|конструкц\w*|оформлен\w*)\b",
        text,
    ):
        return _result("relevant", "informational", "corner_kitchen_design_content")
    if re.search(r"\bкухн\w*.*\bуглов\w*\b|\bуглов\w*.*\bкухн\w*\b", text):
        return _result("relevant", intent, "corner_kitchen_product_context")
    if re.search(r"\b(?:кухн\w*|кухон\w*)\b", text) and any(term in text for term in (
        "красив", "вариант", "хорош", "луч", "рейтинг", "нов", "качеств", "высот", "установ",
        "установк", "монтаж", "дизайн", "проект", "планиров", "интерьер",
        "цвет", "стиль", "современн", "бел", "черн", "сер", "маленьк",
        "больш", "недорог", "отзыв", "москв", "спб", "кв м", "площад",
        "как сделать", "в квартире", "в хрущевке", "кухня гостиная", "своими руками", "меньш", "ширин", "кв ",
    )):
        return _result("relevant", intent, "kitchen_design_or_commercial_context")
    if re.search(r"\bза\s+сколько\s+купили\s+кухн\w*\b", text):
        return _result("relevant", "commercial_research", "kitchen_price_research")
    if re.search(r"\bгостин\w*\s+кухн\w*\s+\d+(?:(?:[.,]|\s+)\d+)?\s*(?:м|метр\w*)\b", text):
        return _result("relevant", "informational", "kitchen_living_room_dimensions")
    if any(term in text for term in FURNITURE_TERMS):
        return _result("relevant", intent, "furniture_product_term")
    if "стол" in text and any(term in text for term in ("как сделать", "своими руками", "почему", "чертеж", "высот", "цвет", "масса")):
        return _result("relevant", "informational", "table_product_information")
    if "стол" in text and any(term in text for term in PRODUCT_CONTEXT):
        return _result("relevant", intent, "table_with_product_context")
    if re.search(r"\b(?:кухн\w*|кухон\w*)\b", text) and any(term in text for term in PRODUCT_CONTEXT):
        return _result("relevant", intent, "kitchen_with_product_context")
    if "круглый стол" in text:
        return _result("relevant", intent, "round_table_product_type")
    if "стол" in text or re.search(r"\b(?:кухн\w*|кухон\w*)\b", text):
        return _result("uncertain", intent, "ambiguous_table_or_kitchen_context", "review")
    return _result("irrelevant", intent, "no_furniture_relevance_signal")


def _apply_owner_package_3(query: str) -> dict[str, str]:
    """Apply owner-approved semantic policy after high-priority relevance exclusions."""
    text = " ".join((query or "").casefold().split())
    result = _classify_query_base_shadow(query)
    # Base-classified brands keep their named-entity routing.
    if result.get("segment") == "brand":
        return result
    # Address/phone lookups for component stores remain navigation-review rows;
    # a named component-store lookup alone is not product demand.
    if (
        re.search(r"\b(?:адрес\w*|телефон\w*)\b", text)
        and re.search(r"\bфурнитур\w*\b", text)
        and not re.search(r"\b(?:купить|куплю|заказать|закажу|приобрести|покупк\w*)\b", text)
    ):
        return _result("uncertain", "navigational", "navigation_query_manual_review", "review")
    # Base-classified service/equipment entities already have dedicated segments;
    # later semantic wrappers must not flatten them into generic content.
    if (
        result["relevance"] == "irrelevant"
        or result["segment"] in ("brand", "equipment")
        or result.get("reason") == "marketplace_furniture_making_service"
    ):
        return result

    furniture_context = re.search(
        r"\b(?:мебел\w*|кухн\w*|кухонн\w*|кухонь|стол\w*|столешниц\w*|фасад\w*|диван\w*|шкаф\w*|кресл\w*|стул\w*|кроват\w*|тумб\w*|комод\w*|гарнитур\w*|матрас\w*|полк\w*)\b",
        text,
    )
    if not furniture_context:
        return result

    # Reviews are informational, but named brands retain their separate navigation segment.
    if re.search(r"\b(?:отзыв\w*|мнение\w*|впечатлен\w*|опыт\w*|отзывах)\b", text):
        result["relevance"] = "relevant"
        result["intent"] = "informational"
        result["reason"] = "owner_package_3_reviews_informational"
        return result

    comparison = re.search(
        r"\b(?:сравнен\w*|рейтинг\w*|топ\s*\d*|какая?\s+.{0,30}\s+лучше|какие?\s+.{0,30}\s+лучше|что\s+лучше|лучше\s+ли)\b",
        text,
    )
    if comparison:
        result["relevance"] = "relevant"
        result["intent"] = "commercial_research"
        result["content_intent"] = "informational"
        result["reason"] = "owner_package_3_comparison_both"
        return result

    custom_made = re.search(
        r"\b(?:изготовлен\w*|производств\w*|изготовить|сделать)\b.{0,50}\b(?:на\s+заказ|мебел\w*|кухн\w*|шкаф\w*|стол\w*|диван\w*)\b"
        r"|\b(?:мебел\w*|кухн\w*|шкаф\w*|стол\w*|диван\w*)\b.{0,30}\bна\s+заказ\b"
        r"|\b(?:на\s+заказ|индивидуальн\w*\s+размер\w*)\b.{0,40}\b(?:мебел\w*|кухн\w*|шкаф\w*|стол\w*|диван\w*)\b"
        r"|\b(?:мебел\w*|кухн\w*|шкаф\w*|стол\w*|диван\w*)\b.{0,40}\bиндивидуальн\w*\s+размер\w*\b",
        text,
    )
    if custom_made:
        result["intent"] = "commercial_research"
        result["segment"] = "content"
        result["reason"] = "owner_package_3_custom_furniture_commercial"
        result.pop("content_intent", None)
        return result

    components = re.search(
        r"\b(?:комплектующ\w*|фурнитур\w*|фасад\w*|столешниц\w*|ножк\w*|ручк\w*|опор\w*|направляющ\w*|петл\w*|доводчик\w*|цокол\w*|профил\w*)\b",
        text,
    )
    if components:
        result["relevance"] = "relevant"
        result["intent"] = "commercial_research"
        result["segment"] = "content"
        result["reason"] = "owner_package_3_furniture_components_commercial"
        result.pop("content_intent", None)
        return result

    specialized = re.search(
        r"\b(?:массажн\w*|маникюрн\w*|лабораторн\w*|медицинск\w*|операционн\w*|сварочн\w*|мебел\w*\s+для\s+(?:мастерск\w*|медицинск\w*|лаборатор\w*|салон\w*|клиник\w*)|теннисн\w*)\b",
        text,
    )
    if specialized:
        result["relevance"] = "relevant"
        result["intent"] = "commercial_research"
        result["segment"] = "equipment"
        result["reason"] = "owner_package_3_specialized_furniture_commercial"
        result.pop("content_intent", None)
    return result


def _apply_owner_package_4(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner-approved packages 1–4 with explicit exclusions and B2B rules."""
    text = " ".join((query or "").casefold().split())
    # Package 3 result is supplied by the independent shadow pipeline.
    # A furniture table supplied to a restaurant is a B2B product query, not
    # restaurant content. Resolve this before generic base exclusions.
    if re.search(r"\b(?:стол\w*|мебел\w*)\b.*\bдля\s+(?:ресторан\w*|кафе|отел\w*)\b", text):
        return _result("relevant", "commercial_research", "owner_package_4_b2b_furniture_commercial")
    # Preserve earlier, more specific exclusions (e.g. real estate and cleaning
    # products) instead of relabelling them as furniture-service exclusions.
    if result["relevance"] == "irrelevant" or result["segment"] == "brand":
        return result

    # "Ремонт кухни" alone can mean room renovation or kitchen-furniture repair;
    # keep this underspecified phrase in manual review. Explicit furniture repair
    # remains excluded below.
    ambiguous_kitchen_repair = (
        re.search(r"\b(?:ремонт\w*|реставрац\w*)\b", text)
        and re.search(r"\bкухн\w*\b", text)
        and not re.search(r"\b(?:мебел\w*|гарнитур\w*|фасад\w*|шкаф\w*|столешниц\w*)\b", text)
    )
    if ambiguous_kitchen_repair:
        return _result("uncertain", "ambiguous", "ambiguous_kitchen_repair_context", "review")

    furniture = re.search(
        r"\b(?:мебел\w*|кухн\w*|кухонн\w*|стол\w*|диван\w*|шкаф\w*|кресл\w*|стул\w*|кроват\w*|тумб\w*|комод\w*|гарнитур\w*|матрас\w*|полк\w*|фасад\w*|столешниц\w*)\b",
        text,
    )
    excluded_service = re.search(
        r"\b(?:доставк\w*|сборк\w*|установк\w*|монтаж\w*|ремонт\w*|реставрац\w*|перетяжк\w*|обивк\w*|чистк\w*|химчистк\w*)\b",
        text,
    )
    used_market = re.search(
        r"\b(?:б\s*/?\s*у|бывш\w*\s+в\s+употреблени\w*|подержанн\w*|восстановленн\w*|после\s+реставрац\w*)\b",
        text,
    )
    if furniture and excluded_service:
        # "Furniture for renovation" is a product query; only a repair service
        # directed at furniture is excluded here.
        renovation_context = re.search(r"\bдля\s+ремонт\w*\b", text)
        upholstery_material = re.search(r"\b(?:ткан\w*|материал\w*|обивочн\w*\s+ткан\w*)\b", text) and re.search(r"\bобивк\w*\b", text)
        if renovation_context or upholstery_material:
            pass
        else:
            return _result("irrelevant", "unrelated", "owner_package_4_excluded_service_or_used_furniture", "service")
    if furniture and used_market:
        return _result("irrelevant", "unrelated", "owner_package_4_excluded_service_or_used_furniture")

    b2b = re.search(
        r"\b(?:опт\w*|оптов\w*|поставщик\w*|поставк\w*|для\s+(?:гостиниц\w*|отел\w*|ресторан\w*|кафе|офис\w*|бизнес\w*|организац\w*|предприяти\w*)|корпоративн\w*|коммерческ\w*\s+объект\w*)\b",
        text,
    )
    if b2b and furniture:
        return _result("relevant", "commercial_research", "owner_package_4_b2b_furniture_commercial")

    rental = re.search(r"\b(?:аренд\w*|прокат\w*)\b", text)
    if rental and furniture:
        return _result("relevant", "informational", "owner_package_4_furniture_rental_informational")

    return result


def _apply_owner_package_5(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner-approved packages 1–5; preserve higher-priority exclusions and brands."""
    text = " ".join((query or "").casefold().split())
    # Package 4 result is supplied by the independent shadow pipeline.
    if result.get("segment") == "brand":
        return result

    furniture_context = re.search(
        r"\b(?:мебел\w*|кухн\w*|кухонн\w*|стол\w*|диван\w*|шкаф\w*|кресл\w*|стул\w*|кроват\w*|тумб\w*|комод\w*|гарнитур\w*|матрас\w*|полк\w*|фасад\w*|столешниц\w*)\b",
        text,
    )
    if not furniture_context:
        return result

    # Advice/instructions about caring for furniture are informational; paid cleaning services remain excluded.
    care_advice = re.search(
        r"\b(?:как\s+(?:ухаживать|почистить|очистить|мыть|отмыть|убрать|удалить)|чем\s+(?:почистить|очистить|отмыть|убрать|удалить)|уход\s+за)\b",
        text,
    )
    professional_cleaning = re.search(
        r"\b(?:химчистк\w*|чистк\w*\s+(?:на\s+дому|с\s+выездом|услуг\w*|заказать)|клинин\w*)\b",
        text,
    )
    diy = re.search(
        r"\b(?:как\s+(?:сделать|изготовить|смастерить|собрать)|сделать|изготовить|смастерить)\b|\b(?:своими\s+руками|самостоятельн\w*)\b",
        text,
    )
    drawings = re.search(
        r"\b(?:чертеж\w*|чертёж\w*|схем\w*|эскиз\w*|проект\w*|план(?!ировк)\w*)\b",
        text,
    )
    choice_advice = re.search(
        r"\b(?:как\s+выбрать|как\s+правильно\s+выбрать|выбор\s+(?:мебел\w*|кухн\w*|диван\w*|стол\w*|шкаф\w*)|"
        r"какой\s+.{0,35}\s+(?:лучше\s+)?(?:купить|выбрать)|какая\s+.{0,35}\s+(?:лучше\s+)?(?:купить|выбрать)|"
        r"на\s+что\s+обратить\s+внимание\s+при\s+выборе)\b",
        text,
    )
    care = care_advice and not professional_cleaning
    planning = re.search(
        r"\b(?:как\s+(?:расставить|разместить|расположить)\s+мебел\w*|расстановк\w*\s+(?:мебел\w*|стол\w*|шкаф\w*|диван\w*)|размещени\w*\s+мебел\w*|"
        r"планировк\w*\s+(?:комнат\w*|кухн\w*|квартир\w*)|зонировани\w*\s+комнат\w*)\b",
        text,
    )

    if care and result.get("reason") == "owner_package_4_excluded_service_or_used_furniture":
        return _result("relevant", "informational", "owner_package_5_furniture_care_informational")
    if result.get("relevance") not in ("relevant", "uncertain"):
        return result
    if diy:
        return _result("relevant", "informational", "owner_package_5_diy_furniture_informational")
    if drawings:
        return _result("relevant", "informational", "owner_package_5_drawings_projects_informational")
    if choice_advice:
        return _result("relevant", "informational", "owner_package_5_furniture_choice_informational")
    if care:
        return _result("relevant", "informational", "owner_package_5_furniture_care_informational")
    if planning:
        return _result("relevant", "informational", "owner_package_5_furniture_planning_informational")
    return result



def _apply_owner_package_6(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner-approved package 6 price and financial intent rules."""
    text = " ".join((query or "").casefold().split())
    # Package 5 result is supplied by the independent shadow pipeline.
    if result.get("segment") == "brand" or result.get("relevance") == "irrelevant" or result.get("reason") == "used_or_budget_marketplace_not_target_audience":
        return result

    furniture_context = re.search(
        r"\b(?:мебел\w*|кухн\w*|кухонн\w*|столешниц\w*|стол\w*|диван\w*|шкаф\w*|кресл\w*|стул\w*|кроват\w*|тумб\w*|комод\w*|гарнитур\w*|матрас\w*|полк\w*|фасад\w*|кроват\w*|кухонн\w*)\b",
        text,
    )
    if not furniture_context:
        return result

    budget = re.search(
        r"\b(?:недорог\w*|деш[её]в\w*|бюджетн\w*|эконом(?:-?класс\w*)?|по\s+низк\w*\s+цен\w*|недорог\w*\s+цен\w*)\b",
        text,
    )
    sales = re.search(
        r"\b(?:скидк\w*|акци\w*|распродаж\w*|ликвидац\w*|черн\w*\s+пятниц\w*|промокод\w*)\b",
        text,
    )
    if budget:
        return _result("irrelevant", "unrelated", "owner_package_6_excluded_budget_furniture")
    if sales:
        return _result("irrelevant", "unrelated", "owner_package_6_excluded_sales_promotions")

    price = re.search(
        r"\b(?:цен\w*|стоимост\w*|сколько\s+стоит|поч[её]м\s+(?:стоит|обойд[её]тся)|прайс-лист\w*)\b",
        text,
    )
    availability = re.search(
        r"\b(?:в\s+наличи\w*|наличи\w*|есть\s+(?:ли\s+)?(?:в\s+продаж\w*|в\s+магазин\w*|шкаф\w*|мебел\w*|кухн\w*|диван\w*)|доступн\w*|купить\s+.{0,30}\s+сегодня|самовывоз\w*)\b",
        text,
    )
    financing = re.search(
        r"\b(?:рассрочк\w*|кредит\w*|кредитовани\w*|ежемесячн\w*\s+плат[её]ж\w*)\b",
        text,
    )
    if price:
        return _result("relevant", "commercial_research", "owner_package_6_furniture_price_commercial")
    if availability:
        return _result("relevant", "commercial_research", "owner_package_6_furniture_availability_commercial")
    if financing:
        return _result("relevant", "commercial_research", "owner_package_6_furniture_financing_commercial")
    return result



def _apply_owner_package_7(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner-approved package 7 furniture type/configuration rules."""
    text = " ".join((query or "").casefold().split())
    if result.get("segment") == "brand" or result.get("relevance") == "irrelevant":
        return result

    furniture_context = re.search(
        r"\b(?:мебел\w*|кухн\w*|кухонн\w*|стол\w*|диван\w*|шкаф\w*|кресл\w*|стул\w*|кроват\w*|тумб\w*|комод\w*|гарнитур\w*|матрас\w*|полк\w*|фасад\w*|столешниц\w*)\b",
        text,
    )
    if not furniture_context:
        return result

    # Specific how-to, drawing, care and room-layout intent remains informational.
    if result.get("reason") in {
        "owner_package_5_diy_furniture_informational",
        "owner_package_5_drawings_projects_informational",
        "owner_package_5_furniture_care_informational",
        "owner_package_5_furniture_planning_informational",
    }:
        return result

    modular = re.search(r"\b(?:модульн\w*|секционн\w*)\b", text)
    built_in_or_case = re.search(r"\b(?:встроенн\w*|корпусн\w*)\b", text)
    transformer_or_foldable = re.search(r"\b(?:трансформер\w*|раскладн\w*|складн\w*|откидн\w*)\b", text)
    sets = re.search(r"\b(?:гарнитур\w*|комплект\w*|набор\w*)\b", text)
    room_purpose = re.search(
        r"\b(?:мебел\w*|гарнитур\w*)\s+для\s+(?:спальн\w*|прихож\w*|детск\w*|гостин\w*|ванн\w*|кухн\w*|кабинет\w*|офис\w*)\b",
        text,
    )
    if modular or built_in_or_case or transformer_or_foldable or sets or room_purpose:
        return _result("relevant", "commercial_research", "owner_package_7_furniture_type_configuration_commercial")
    return result



def _apply_owner_package_8(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner-approved style, color and visual-characteristic decisions."""
    text = " ".join((query or "").casefold().split())
    if result.get("segment") == "brand" or result.get("relevance") == "irrelevant":
        return result
    if re.search(r"\b(?:рабоч\w*\s+стол\w*|стол\w*\s+(?:компьютер\w*|письменн\w*))\b", text):
        return result
    if re.search(r"\b(?:сайт|официальн\w*|адрес|телефон|каталог|магазин)\b", text):
        return result

    furniture_context = re.search(
        r"\b(?:мебел\w*|кухн\w*|кухонн\w*|диван\w*|шкаф\w*|кресл\w*|стул\w*|кроват\w*|тумб\w*|комод\w*|гарнитур\w*|матрас\w*|полк\w*|фасад\w*|столешниц\w*|интерьер\w*)\b",
        text,
    )
    if not furniture_context:
        return result

    if re.search(r"\b(?:антитренд\w*|устаревш\w*\s+(?:тренд\w*|тенденц\w*)|вышедш\w*\s+из\s+мод\w*)\b", text):
        return _result("irrelevant", "unrelated", "owner_package_8_excluded_outdated_furniture_trends")

    if re.search(r"\b(?:истори\w*|историческ\w*)\b", text) and re.search(r"\b(?:стил\w*|мебел\w*)\b", text):
        return _result("relevant", "informational", "owner_package_8_furniture_style_history_informational")
    if re.search(r"\b(?:своими\s+руками|самостоятельн\w*|как\s+(?:сделать|создать|разработать))\b", text) and re.search(r"\b(?:дизайн\w*|мебел\w*)\b", text):
        return _result("relevant", "informational", "owner_package_8_diy_furniture_design_informational")
    if re.search(r"\b(?:тренд\w*|тенденц\w*|модн\w*)\b", text) and re.search(r"\b20\d{2}\b", text):
        return _result("relevant", "informational", "owner_package_8_furniture_trends_informational")

    style = re.search(
        r"\b(?:лофт\w*|классическ\w*|современн\w*|скандинавск\w*|прованс\w*|минимализм\w*|хай[ -]?тек\w*)\b",
        text,
    )
    modern_and_fashionable = re.search(
        r"\b(?:современн\w*\s+и\s+модн\w*|модн\w*\s+и\s+современн\w*)\b",
        text,
    )
    if style and not modern_and_fashionable:
        return _result("relevant", "commercial_research", "owner_package_8_furniture_style_potential_buyer")

    visual_commercial = re.search(
        r"\b(?:бел\w*|черн\w*|сер\w*|бежев\w*|зелен\w*|син\w*|красн\w*|цвет\w*|сочетан\w*|под\s+(?:дерев\w*|камень|мрамор\w*)|глянц\w*|матов\w*|фактур\w*|текстур\w*|поверхност\w*|отделк\w*|покрыти\w*|дизайнерск\w*|красив\w*|необычн\w*|фото\w*|картинк\w*|изображен\w*|современн\w*|модн\w*|новинк\w*|актуальн\w*|интерьер\w*)\b",
        text,
    )
    if visual_commercial:
        return _result("relevant", "commercial_research", "owner_package_8_furniture_visual_characteristics_commercial")
    return result



def _apply_owner_package_9(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner-approved package 9 boundaries for tables, kitchens and product families."""
    text = " ".join((query or "").casefold().split())
    if result.get("segment") == "brand":
        return result

    furniture_context = re.search(
        r"\b(?:мебел\w*|кух(?:н\w*|онь)|стол\w*|диван\w*|шкаф\w*|кресл\w*|кроват\w*|тумб\w*|комод\w*|гарнитур\w*|матрас\w*|полк\w*|стеллаж\w*)\b",
        text,
    )
    if not furniture_context:
        return result

    # Decision 16: kitchen-set replacement remains unresolved.
    if re.search(r"\b(?:замен\w*|вместо\s+стар\w*|нов\w*\s+вместо\s+стар\w*)\b", text) and re.search(
        r"\b(?:кух(?:н\w*|онь)|гарнитур\w*)\b", text
    ):
        return _result("uncertain", "ambiguous", "owner_package_9_kitchen_set_replacement_review", "review")

    # Decision 15: unqualified kitchen-repair phrasing is excluded.
    if re.search(r"\b(?:ремонт\w*|реставрац\w*)\b", text) and re.search(r"\bкух\w*\b", text):
        return _result("irrelevant", "unrelated", "owner_package_9_excluded_ambiguous_kitchen_repair")

    # Preserve pre-existing non-furniture exclusions and service/equipment routing.
    if result.get("segment") in {"service", "equipment"}:
        return result
    if result.get("relevance") == "irrelevant" and result.get("reason") != "no_furniture_relevance_signal":
        return result

    # Package 29 takes precedence over generic product/purchase positives:
    # ready-made furniture searches on marketplaces are outside the target audience.
    # Explicit service leads were returned above and are never collapsed into listings.
    marketplace = re.search(r"\b(?:авито|ozon\w*|озон\w*|wildberries\w*|вайлдберриз\w*|яндекс\s+маркет\w*)\b", text)
    marketplace_furniture = re.search(
        r"\b(?:мебел\w*|кухн\w*|диван\w*|шкаф\w*|стол\w*|кресл\w*|кроват\w*|комод\w*|тумб\w*|стул\w*|матрас\w*|гарнитур\w*|столешниц\w*)\b",
        text,
    )
    if marketplace and marketplace_furniture:
        return _result("irrelevant", "unrelated", "owner_package_29_excluded_marketplace_furniture")

    # Decision 9: combined kitchen-living-room intent is excluded, unless a concrete kitchen-furniture item is requested.
    living_room = re.search(r"\bгостин(?:ая|ой|ую|ые|ых|ыми)\b", text)
    combined_kitchen_living = re.search(r"\bкух(?:н\w*|онь)\b", text) and living_room and not re.search(
        r"\b(?:раздельн\w*|отдельн\w*|отделенн\w*)\b", text
    )
    concrete_kitchen_item = re.search(
        r"\b(?:мебел\w*|гарнитур\w*|кухонн\w*\s+мебел\w*|столешниц\w*|фасад\w*|"
        r"купить\s+(?:кух(?:н\w*|онь)|стол\w*|мебел\w*)|заказать\s+(?:кух(?:н\w*|онь)|стол\w*|мебел\w*))\b",
        text,
    )
    if combined_kitchen_living and not concrete_kitchen_item:
        return _result("irrelevant", "unrelated", "owner_package_9_excluded_kitchen_living_room")

    # Decision 20: used/free/seller intent is excluded; do not confuse free design with free furniture or property sales.
    real_estate_context = re.search(r"\b(?:квартир\w*|недвижимост\w*|риелтор\w*)\b", text)
    free_design_service = re.search(r"\b(?:дизайн\w*|проект\w*|программ\w*|приложени\w*|скачат\w*|скачать)\b", text)
    if not real_estate_context and not free_design_service and re.search(
        r"\b(?:б\s*/?\s*у|подержанн\w*|бесплатн\w*|даром|отдам|продам|продаю|продать)\b", text
    ) and re.search(r"\b(?:мебел\w*|диван\w*|шкаф\w*|стол\w*|кух(?:н\w*|онь)|матрас\w*|стеллаж\w*)\b", text):
        if not re.search(r"\b(?:вывоз|утилизац\w*|демонтаж)\b", text):
            return _result("irrelevant", "unrelated", "owner_package_9_excluded_used_free_seller_furniture")

    # Preserve the physical-desk / digital-desktop boundary and explicit service language.
    if re.search(r"\b(?:вывоз|утилизац\w*|демонтаж)\b", text):
        return result
    if re.search(r"\b(?:рабоч\w*\s+стол\w*|стол\w*\s+компьютер\w*|обои\b.*\bрабоч\w*\s+стол\w*)", text):
        return result

    # Decision 7: small/narrow/area-qualified kitchens without a clear furniture product stay in manual review.
    small_kitchen = re.search(r"\b(?:маленьк\w*|мал\w*|узк\w*)\b", text) or re.search(
        r"\b(?:меньше|до)\s+\d+(?:[.,]\d+)?\s*(?:кв\.?\s*м|кв|м)\b|\b\d+(?:[.,]\d+)?\s*(?:кв\.?\s*м|кв|м²)\b|\bширин\w*\s+\d+(?:[.,]\d+)?\b",
        text,
    )
    if small_kitchen and re.search(r"\bкух(?:н\w*|онь)\b", text) and not re.search(
        r"\b(?:гарнитур\w*|кухонн\w*\s+мебел\w*|углов\w*|п-образн\w*|прям\w*|стол\w*|шкаф\w*|купить|заказать|цена|стоимост\w*)\b",
        text,
    ):
        return _result("uncertain", "ambiguous", "owner_package_9_small_kitchen_manual_review", "review")

    # Decision 8: generic modern-kitchen / design phrasing is informational.
    if re.search(r"\bкух(?:н\w*|онь)\b", text) and re.search(r"\b(?:дизайн\w*|иде\w*|современн\w*)\b", text) and not re.search(
        r"\b(?:гарнитур\w*|кухонн\w*\s+мебел\w*)\b", text
    ):
        return _result("relevant", "informational", "owner_package_9_kitchen_design_informational")

    # Preserve existing commercial/transactional product intent and previously approved owner-package rules.
    if result.get("relevance") == "relevant" and result.get("intent") in {"commercial_research", "transactional"}:
        return result
    if result.get("reason") in {
        "owner_package_5_diy_furniture_informational",
        "owner_package_5_drawings_projects_informational",
        "owner_package_5_furniture_choice_informational",
        "owner_package_5_furniture_care_informational",
        "owner_package_5_furniture_planning_informational",
        "owner_package_6_furniture_price_commercial",
        "owner_package_6_furniture_availability_commercial",
        "owner_package_6_furniture_financing_commercial",
        "owner_package_7_furniture_type_configuration_commercial",
        "owner_package_8_furniture_visual_characteristics_commercial",
        "owner_package_8_furniture_style_history_informational",
        "owner_package_8_diy_furniture_design_informational",
        "owner_package_8_furniture_trends_informational",
    }:
        return result

    # Decision 17: generic, unbranded furniture-store/site navigation is commercial; preserve product-specific hardware-address ambiguity.
    if re.search(r"\bфурнитур\w*\b", text) and re.search(r"\b(?:адрес\w*|телефон\w*|магазин\w*)\b", text):
        return result
    if re.search(r"\b(?:мебел\w*|магазин\w*)\b", text) and re.search(
        r"\b(?:сайт\w*|официальн\w*|каталог\w*|магазин\w*)\b", text
    ):
        return _result("relevant", "commercial_research", "owner_package_9_generic_store_navigation_commercial")

    # Owner package 29: ready-made furniture searches on marketplaces are outside
    # the target audience. Explicit custom-manufacturing and assembly-service intent
    # remains a service lead and must not be swallowed by the marketplace exclusion.
    if re.search(r"\b(?:авито|ozon|озон|wildberries|вайлдберриз|яндекс\s+маркет)\b", text):
        if re.search(r"\b(?:изготовлен\w*|производств\w*|сделать\s+на\s+заказ|сборк\w*|сборщик\w*)\b", text) and re.search(r"\bмебел\w*\b", text):
            return _result("relevant", "commercial_research", "marketplace_furniture_making_service", "service")
        if re.search(r"\b(?:мебел\w*|кухн\w*|диван\w*|шкаф\w*|стол\w*|кресл\w*|кроват\w*|комод\w*|тумб\w*|стул\w*|матрас\w*|гарнитур\w*|столешниц\w*)\b", text):
            return _result("irrelevant", "unrelated", "owner_package_29_excluded_marketplace_furniture")
        return _result("relevant", "commercial_research", "owner_package_9_marketplace_destination_commercial")

    # Decision 4: table photos and beautiful tables in furniture context are commercial.
    if re.search(r"\b(?:фото\w*|картинк\w*|изображен\w*|красив\w*)\b", text) and re.search(r"\bстол\w*\b", text):
        return _result("relevant", "commercial_research", "owner_package_9_table_visual_commercial")

    # Decision 5: standing and height-adjustable tables are commercial.
    if re.search(
        r"\b(?:стол\w*\s+стоя|стояч\w*\s+стол\w*|стоящ\w*\s+стол\w*|"
        r"стол\w*\s+с\s+регулировк\w*\s+высот\w*|стол\w*\s+с\s+регулируем\w*\s+высот\w*|"
        r"регулируем\w*\s+по\s+высот\w*\s+стол\w*|стол\w*\s+трансформер\w*)\b",
        text,
    ):
        return _result("relevant", "commercial_research", "owner_package_9_functional_table_commercial")

    # Decision 6: concrete kitchen-set configurations are commercial.
    if re.search(r"\b(?:углов\w*|п-образн\w*|прям\w*)\b", text) and re.search(r"\bкух(?:н\w*|онь)\b", text):
        if re.search(r"\b(?:дизайн\w*|иде\w*|планировк\w*|интерьер\w*|стил\w*|пример\w*|видео|образц\w*|своими\s+руками)\b", text):
            return _result("relevant", "informational", "owner_package_9_kitchen_design_informational")
        return _result("relevant", "commercial_research", "owner_package_9_kitchen_set_configuration_commercial")

    # Decisions 1–3 and 10–14: bare product names are informational without a purchase signal.
    bare_product = re.search(
        r"\b(?:кругл\w*|овальн\w*|прямоугольн\w*|больш\w*|маленьк\w*|высок\w*|"
        r"стол\w*\s+(?:кругл\w*|овальн\w*|прямоугольн\w*|больш\w*|маленьк\w*|высок\w*)|"
        r"обеден\w*|кухонн\w*|письменн\w*|стол\w*\s+(?:обеден\w*|кухонн\w*|письменн\w*)|"
        r"диван-кроват\w*|диван\w*|кресл\w*|мягк\w*\s+мебел\w*|"
        r"ортопедическ\w*\s+матрас\w*|матрас\w*|шкаф-купе|распашн\w*\s+шкаф\w*|"
        r"углов\w*\s+шкаф\w*|шкаф\w*\s+углов\w*|комод\w*|тумб\w*|стеллаж\w*|книжн\w*\s+полк\w*)\b",
        text,
    )
    if bare_product:
        return _result("relevant", "informational", "owner_package_9_bare_product_informational")

    return result


def _apply_owner_package_10(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner-approved package 10 boundaries for small kitchens and work desks."""
    text = " ".join((query or "").casefold().split())
    if result.get("segment") == "brand":
        return result

    # Decision 20: explicit PC/laptop desktop wording is digital, not furniture.
    if re.search(r"\bрабоч\w*\s+стол\w*\s+(?:пк|ноутбук\w*)\b", text):
        return _result("irrelevant", "unrelated", "owner_package_10_excluded_computer_desktop")

    # Preserve the established service segment for explicit kitchen-furniture repair work.
    if re.search(r"\b(?:ремонт\w*|реставрац\w*|перетяжк\w*|чистк\w*)\b", text) and re.search(r"\bкух\w*\b", text) and re.search(r"\bмебел\w*\b", text):
        return _result("irrelevant", "unrelated", "owner_package_4_excluded_service_or_used_furniture", "service")

    # Preserve established explicit service/equipment and non-furniture exclusions.
    if result.get("segment") in {"service", "equipment"}:
        return result
    if result.get("relevance") == "irrelevant" and result.get("reason") != "no_furniture_relevance_signal":
        return result

    # Decisions 18–19: desk quality is manual; beautiful physical desks are commercial.
    if re.search(r"\bрабоч\w*\s+стол\w*\b", text) and re.search(r"\b(?:качеств\w*|качество)\b", text):
        return _result("uncertain", "ambiguous", "owner_package_10_work_desk_quality_manual_review", "review")
    if re.search(r"\bрабоч\w*\s+стол\w*\b", text) and re.search(r"\b(?:красив\w*|красот\w*)\b", text):
        return _result("relevant", "commercial_research", "owner_package_10_beautiful_work_desk_commercial")

    kitchen = re.search(r"\bкух\w*\b", text)
    small = re.search(r"\b(?:маленьк\w*|мал\w*|узк\w*)\b", text)
    area = re.search(r"\b\d+(?:[.,]\d+)?\s*(?:кв\.?\s*м|кв|м²)\b|\b(?:площад\w*|метраж)\b", text)
    if kitchen:
        # Decision 16 overrides package 9's replacement review with informational intent.
        if re.search(r"\b(?:замен\w*|поменя\w*|смен\w*)\b", text) and re.search(r"\b(?:стар\w*|нов\w*|гарнитур\w*|кухн\w*)\b", text):
            return _result("relevant", "informational", "owner_package_10_kitchen_set_replacement_informational")
        # Decision 17: generic updating remains informational.
        if re.search(r"\bобнов\w*\b", text):
            return _result("relevant", "informational", "owner_package_10_kitchen_update_informational")

        # Planning/arrangement stays manual even when the phrase mentions furniture.
        if small and re.search(r"\b(?:планировк\w*|расстановк\w*)\b", text):
            return _result("uncertain", "ambiguous", "owner_package_10_small_kitchen_layout_manual_review", "review")
        # Clear product/set signals outrank small-kitchen ambiguity.
        if re.search(r"\bгарнитур\w*\b", text):
            return _result("relevant", "commercial_research", "owner_package_10_small_kitchen_set_commercial")
        if small and re.search(r"\bмебел\w*\b", text):
            return _result("relevant", "commercial_research", "owner_package_10_small_kitchen_furniture_commercial")
        if small and re.search(r"\b(?:углов\w*|прям\w*)\b", text):
            return _result("relevant", "commercial_research", "owner_package_10_small_kitchen_configuration_commercial")
        if small and re.search(r"\b(?:бел\w*|черн\w*|сер\w*|бежев\w*|цвет\w*|под\s+дерев\w*)\b", text):
            return _result("relevant", "commercial_research", "owner_package_10_small_kitchen_color_commercial")

        # Small-kitchen photo/design/layout boundaries.
        if small and re.search(r"\b(?:фото\w*|картинк\w*)\b", text) and not area:
            return _result("relevant", "informational", "owner_package_10_small_kitchen_photos_informational")
        if small and area and re.search(r"\b(?:фото\w*|картинк\w*)\b", text):
            return _result("uncertain", "ambiguous", "owner_package_10_small_kitchen_area_photos_manual_review", "review")
        if small and re.search(r"\bинтерьер\w*\b", text):
            return _result("irrelevant", "unrelated", "owner_package_10_small_kitchen_interior_excluded")
        if small and re.search(r"\b(?:планировк\w*|расстановк\w*)\b", text):
            return _result("uncertain", "ambiguous", "owner_package_10_small_kitchen_layout_manual_review", "review")
        if small and re.search(r"\b(?:дизайн\w*|иде\w*)\b", text) and not re.search(r"\bсовременн\w*\b", text):
            return _result("uncertain", "ambiguous", "owner_package_10_small_kitchen_design_manual_review", "review")
        if small and re.search(r"\bсовременн\w*\b", text):
            return _result("relevant", "informational", "owner_package_10_small_kitchen_modern_informational")
        if small and re.search(r"\b(?:хрущевк\w*|хрущёвк\w*|квартир\w*)\b", text):
            return _result("relevant", "informational", "owner_package_10_small_kitchen_location_informational")
        if small and re.search(r"\b(?:размер\w*|стандарт\w*)\b", text):
            return _result("relevant", "informational", "owner_package_10_small_kitchen_dimensions_informational")
        if small and re.search(r"\b(?:хорош\w*|качеств\w*)\b", text):
            return _result("uncertain", "ambiguous", "owner_package_10_small_kitchen_quality_manual_review", "review")
        if re.search(r"\b(?:хорош\w*|качеств\w*)\b", text) and not re.search(r"\b(?:гарнитур\w*|мебел\w*|бренд\w*|производител\w*)\b", text):
            return _result("uncertain", "ambiguous", "owner_package_10_generic_kitchen_quality_manual_review", "review")

        # Decision 15: generic kitchen category plus a city/region is commercial.
        # Preserve already-resolved transactional, catalog and navigation routing.
        if re.search(r"\b(?:москв\w*|спб|санкт[- ]петербург\w*|питер\w*|екатеринбург\w*|казан\w*|новосибирск\w*)\b", text):
            if result.get("intent") == "navigational" or re.search(r"\b(?:адрес\w*|телефон\w*|официальн\w*|сайт\w*|каталог\w*|магазин\w*)\b", text):
                return result
            if result.get("intent") in {"transactional", "commercial_research"}:
                return result
            return _result("relevant", "commercial_research", "owner_package_10_kitchen_city_category_commercial")
    return result


def _apply_owner_package_11(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner-approved package 11 kitchen-quality and small-kitchen decisions."""
    text = " ".join((query or "").casefold().split())
    if result.get("segment") == "brand":
        return result

    # Decision 20 is a deliberate override of generic navigation review.
    if re.search(r"\bавито\b", text) and re.search(r"\bрабоч\w*\s+стол\w*\b", text):
        return _result("irrelevant", "unrelated", "owner_package_11_excluded_avito_work_desk")

    kitchen = re.search(r"\bкух\w*\b", text)
    small = re.search(r"\b(?:маленьк\w*|мал\w*|узк\w*)\b", text)
    area = re.search(r"\b\d+(?:[.,]\d+)?\s*(?:кв\.?\s*м|кв|м²|м|метр\w*|квадрат\w*)\b|\b(?:меньше|до)\s+\d+(?:[.,]\d+)?\s*(?:кв\.?\s*м|кв|м²|м)\b", text)

    # Reviews of kitchens are explicitly outside the target query set.
    if kitchen and re.search(r"\b(?:отзыв\w*|мнен\w*)\b", text) and not re.search(r"\b(?:для\s+кух\w*|столешниц\w*|посуд\w*|измельчител\w*)\b", text):
        return _result("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_reviews")

    if kitchen:
        # Exclude only the standalone appliance/finish/pest topics described by the owner.
        if small and re.search(r"\bхолодильник\w*\b", text) and not re.search(r"\b(?:дизайн\w*|фото\w*|картинк\w*|гарнитур\w*|мебел\w*)\b", text):
            return _result("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_nonfurniture")
        if small and re.search(r"\b(?:обо(?:и|ев|ям|ями|ях|й|я)|стен\w*)\b", text):
            return _result("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_nonfurniture")
        if small and re.search(r"\b(?:жучк\w*|насеком\w*)\b", text):
            return _result("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_nonfurniture")
        if small and re.search(r"\b(?:диван\w*|диванчик\w*)\b", text):
            return _result("irrelevant", "unrelated", "owner_package_11_excluded_small_kitchen_sofa")

        # Area-qualified design is excluded; area-qualified photos retain package 10 manual review.
        if area and re.search(r"\b(?:дизайн\w*|иде\w*)\b", text):
            return _result("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_design_area")
        if area and re.search(r"\b(?:фото\w*|картинк\w*)\b", text):
            return result
        if area and not re.search(r"\b(?:гарнитур\w*|мебел\w*|шкаф\w*|фасад\w*|столешниц\w*|купить|заказать)\b", text):
            return _result("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_area_only")

        # Interior is explicitly informational, overriding package 10's earlier exclusion.
        if small and re.search(r"\bинтерьер\w*\b", text):
            return _result("relevant", "informational", "owner_package_11_small_kitchen_interior_informational")

    # Do not overwrite pre-existing unrelated, navigation, or marketplace decisions.
    if result.get("relevance") == "irrelevant":
        return result
    if result.get("segment") == "review" and (result.get("intent") == "navigational" or re.search(r"\b(?:сайт|официальн\w*|адрес|телефон|каталог|магазин)\b", text)):
        return result
    if kitchen and re.search(r"\b(?:авито|ozon|озон|wildberries|вайлдберриз)\b", text):
        return result

    # Preserve advice/forum/noise fragments that happen to contain "good kitchen".
    if kitchen and re.search(r"\b(?:правил\w*|форум\w*|сами\s+хорош\w*|последн\w*|люд\w*|ирин\w*)\b", text):
        return result

    # Keep the previously approved comparison/research dual intent.
    if result.get("intent") == "commercial_research" and result.get("content_intent") == "informational":
        return result

    # Quality wording means the kitchen product itself, not an incidental positive phrase.
    kitchen_quality = re.search(
        r"\b(?:хорош\w*|качественн\w*|качеств\w*)\s+(?:(?:маленьк\w*|малогабаритн\w*|встроенн\w*|кухонн\w*)\s+)?кух\w*\b"
        r"|\bкачество\s+кух\w*\b|\bкух\w*\s+хорош\w*\b"
        r"|\bкак(?:ие|ая)\s+кух\w*\s+(?:хорош\w*|лучш\w*)\b|\bвыбрат\w*\s+хорош\w*\s+кух\w*\b",
        text,
    )
    if kitchen and kitchen_quality and not re.search(r"\bв\s+хорош\w*\s+качеств\w*\b", text):
        return _result("relevant", "commercial_research", "owner_package_11_kitchen_quality_commercial")

    if kitchen and small:
        if re.search(r"\b(?:дизайн\w*|иде\w*)\b", text):
            return _result("relevant", "commercial_research", "owner_package_11_small_kitchen_design_commercial")
        if re.search(r"\b(?:планировк\w*|перепланиров\w*|расстанов\w*|план\w*|проект\w*|сдела\w*)\b", text):
            return _result("relevant", "informational", "owner_package_11_small_kitchen_planning_informational")
        if result.get("relevance") == "relevant" and result.get("intent") in {"commercial_research", "transactional", "informational"}:
            return result
        if re.search(r"\bстил\w*\b", text):
            return _result("relevant", "informational", "owner_package_11_small_kitchen_style_informational")
        if re.search(r"\b(?:квартир\w*|комнат\w*)\b", text):
            return _result("relevant", "informational", "owner_package_11_small_kitchen_location_informational")
        if re.fullmatch(r"(?:маленьк\w*|мал\w*|узк\w*)\s+кух\w*|кух\w*\s+(?:маленьк\w*|мал\w*|узк\w*)", text):
            return _result("relevant", "informational", "owner_package_11_small_kitchen_bare_informational")

    return result





def _apply_owner_packages_12_to_16(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply owner decisions from packages 12–16 without overriding product intent."""
    text = " ".join((query or "").casefold().split())
    if not text or result.get("segment") == "brand":
        return result
    # Keep package 10–11 small-kitchen manual-review decisions intact; later
    # generic material/price/custom signals must not promote incidental phrases.
    if re.search(r"\bкух\w*\b", text) and re.search(r"\b(?:маленьк\w*|мал\w*|узк\w*)\b", text):
        return result

    repair_action_override = re.search(
        r"\b(?:ремонт\w*|реставрац\w*|восстановлени\w*|перетяжк\w*|покрас\w*|перекрас\w*|обновлени\w*)\s+(?:мебел\w*|диван\w*|кресл\w*|стул\w*|шкаф\w*|кухн\w*|стол\w*)\b|\b(?:мебел\w*|диван\w*|кресл\w*|стул\w*|шкаф\w*|кухн\w*|стол\w*)\s+(?:ремонт\w*|реставрац\w*|перетяжк\w*)\b",
        text,
    )
    if repair_action_override:
        repair_segment = "service" if result.get("segment") == "service" else "content"
        return _result("irrelevant", "unrelated", "owner_package_16_excluded_furniture_repair_or_parts", repair_segment)
    if result.get("relevance") == "irrelevant" or result.get("segment") in {"service", "equipment"}:
        return result

    # Exact owner-confirmed non-target query patterns. Keep these narrow so
    # generic material/care/navigation queries retain their existing routing.
    if re.search(r"\bдетск\w*\s+стол\w*\b", text) or (
        re.search(r"\bадрес\b", text)
        and re.search(r"\bмагазин\w*\b", text)
        and re.search(r"\bдетск\w*\s+мебел\w*\b", text)
    ):
        return _result("irrelevant", "unrelated", "owner_package_32_excluded_child_furniture")
    if (
        re.search(r"\bстол\w*\s+кругл\w*\s+дерев\w*\b", text)
        or re.search(r"\bстол\w*\s+кругл\w*\s+стеклянн\w*\b", text)
        or re.search(r"\bкухн\w*\s+мдф\b.{0,20}\bлучш\w*\b", text)
        or re.search(r"\bмебел\w*\s+под\s+дерев\w*\b", text)
    ):
        return _result("irrelevant", "unrelated", "owner_package_32_excluded_non_target_material_furniture")
    if re.search(r"\bткан\w*\s+для\s+обивк\w*\s+мягк\w*\s+мебел\w*\b", text):
        return _result("irrelevant", "unrelated", "owner_package_32_excluded_upholstery_fabric_component")
    if re.search(r"\bмебел\w*\s+для\s+ремонт\w*\b", text):
        return _result("irrelevant", "unrelated", "owner_package_32_excluded_furniture_for_repair")

    # Children's-room furniture is excluded; individual children's products and store navigation remain.
    child_room = re.search(
        r"\b(?:для\s+детск\w*\s+комнат\w*|в\s+детск\w*\s+комнат\w*|детск\w*\s+комнат\w*\s+мебел\w*|детск\w*\s+мебел\w*)\b", text
    )
    if child_room and not re.search(r"\b(?:адрес|телефон|магазин|каталог|купить|цена)\b", text):
        return _result("irrelevant", "unrelated", "owner_package_12_excluded_childrens_room_furniture")

    # Explicit material-led descriptions only; don't treat "под дерево" as material.
    metal = re.search(r"\b(?:металлическ\w*|металлокаркас\w*|мебел\w*\s+из\s+металл\w*)\b", text)
    excluded_material = re.search(
        r"\b(?:деревянн\w*\s+мебел\w*|мебел\w*\s+из\s+(?:дерев\w*|массив\w*|мдф|лдсп|дсп|стекл\w*|пластик\w*|ротанг\w*|фанер\w*)|мебел\w*\s+(?:из\s+)?(?:мдф|лдсп|дсп)|стеклянн\w*\s+мебел\w*|пластиков\w*\s+мебел\w*|плетен\w*\s+мебел\w*|мебел\w*\s+из\s+ротанг\w*)\b",
        text,
    )
    if metal:
        return _result("relevant", "commercial_research", "owner_package_13_metal_furniture_commercial")
    if excluded_material:
        return _result("irrelevant", "unrelated", "owner_package_13_excluded_nonmetal_material_furniture")

    # Explicit budget/discount positioning; avoid incidental price language.
    product = re.search(r"\b(?:мебел\w*|кухн\w*|диван\w*|шкаф\w*|стол\w*|кроват\w*)\b", text)
    premium = re.search(r"\b(?:элитн\w*|премиальн\w*|дорог\w*|люксов\w*|роскошн\w*)\b", text)
    price_excluded = re.search(r"\b(?:дешев\w*|недорог\w*|бюджетн\w*|эконом\w*|средн\w*\s+ценов\w*|скидк\w*|акци\w*|распродаж\w*|уценк\w*)\b", text)
    if product and premium:
        return _result("relevant", "commercial_research", "owner_package_14_premium_furniture_commercial")
    if product and price_excluded:
        return _result("irrelevant", "unrelated", "owner_package_14_excluded_budget_or_discount_furniture")

    # Bespoke manufacture and made-to-measure intent.
    furniture = re.search(
        r"\b(?:мебел\w*|гарнитур\w*|диван\w*|шкаф\w*|кресл\w*|стул\w*|кроват\w*|стол\w*|комод\w*|тумб\w*|полк\w*|стеллаж\w*|кухн\w*|матрас\w*)\b",
        text,
    )
    custom = re.search(
        r"\b(?:на\s+заказ|по\s+индивидуальн\w*\s+размер\w*|нестандартн\w*\s+размер\w*|индивидуальн\w*\s+проект\w*|по\s+эскиз\w*|по\s+чертеж\w*|авторск\w*|эксклюзивн\w*|собственн\w*\s+производств\w*|изготовлени\w*|производств\w*|ручн\w*\s+работ\w*)\b",
        text,
    )
    if custom and furniture:
        return _result("relevant", "commercial_research", "owner_package_15_custom_furniture_manufacture_commercial")

    # DIY is informational; repair is excluded only when it is the requested action.
    diy = re.search(r"\b(?:своими\s+руками|самостоятельн\w*|как\s+(?:сделать|изготовить|собрать)\s+мебел\w*)\b", text)
    if diy and furniture and result.get("intent") != "informational" and not (re.search(r"\bкух\w*\b", text) and re.search(r"\b(?:маленьк\w*|мал\w*|узк\w*)\b", text)):
        return _result("relevant", "informational", "owner_package_16_diy_furniture_informational")
    repair_action = re.search(
        r"\b(?:ремонт\w*|реставрац\w*|восстановлени\w*|перетяжк\w*|покрас\w*|перекрас\w*|обновлени\w*)\s+(?:мебел\w*|диван\w*|кресл\w*|стул\w*|шкаф\w*|кухн\w*|стол\w*)\b|\b(?:мебел\w*|диван\w*|кресл\w*|стул\w*|шкаф\w*|кухн\w*|стол\w*)\s+(?:ремонт\w*|реставрац\w*|перетяжк\w*)\b",
        text,
    )
    spare_parts = re.search(r"\b(?:запчаст\w*|комплектующ\w*|фурнитур\w*)\b.{0,30}\b(?:ремонт\w*|замен\w*)\b|\b(?:ремонт\w*|замен\w*)\b.{0,30}\b(?:запчаст\w*|комплектующ\w*|фурнитур\w*)\b", text)
    if repair_action or spare_parts:
        return _result("irrelevant", "unrelated", "owner_package_16_excluded_furniture_repair_or_parts")
    return result

def _apply_owner_package_33(query: str, result: dict[str, str]) -> dict[str, str]:
    """Exclude owner-confirmed industrial, warehouse, workshop and staff-storage furniture."""
    text = " ".join((query or "").casefold().split())
    if not text or result.get("segment") == "brand":
        return result

    specialized_equipment = re.search(
        r"\b(?:производственн\w*|промышленн\w*|сборочн\w*)\s+(?:рабоч\w*\s+)?стол\w*\b"
        r"|\bстол\w*\s+(?:для\s+)?(?:производств\w*|сборк\w*|монтаж\w*)\b"
        r"|\bверстак\w*\b"
        r"|\b(?:слесарн\w*|столярн\w*|металлообработк\w*|деревообработк\w*)\s+верстак\w*\b"
        r"|\b(?:инструментальн\w*\s+шкаф\w*|шкаф\w*\s+(?:для\s+)?инструмент\w*)\b"
        r"|\b(?:складск\w*\s+(?:стеллаж\w*|полк\w*)|(?:стеллаж\w*|полк\w*)\s+(?:для\s+)?склад\w*|паллетн\w*\s+стеллаж\w*)\b"
        r"|\b(?:шкаф\w*\s+(?:для\s+)?раздевал\w*|раздевал\w*\s+шкаф\w*|металлическ\w*\s+(?:гардеробн\w*\s+)?шкаф\w*\s+(?:для\s+)?(?:одежд\w*|персонал\w*|сотрудник\w*)|шкаф\w*\s+(?:для\s+)?(?:персонал\w*|сотрудник\w*)|локер\w*)\b"
        r"|\b(?:ячейк\w*\s+хранени\w*|камер\w*\s+хранени\w*|шкаф\w*\s+(?:с\s+)?ячейк\w*|ячеист\w*\s+металлическ\w*\s+шкаф\w*)\b"
        r"|\b(?:мебел\w*\s+для\s+мастерск\w*|мебел\w*\s+для\s+автосервис\w*|оснащени\w*\s+автосервис\w*|оборудовани\w*\s+(?:рабоч\w*\s+)?зон\w*\s+автосервис\w*|обустройств\w*\s+(?:рабоч\w*\s+)?зон\w*\s+автосервис\w*)\b"
        r"|\b(?:инструментальн\w*\s+тележк\w*|тележк\w*\s+(?:для\s+)?инструмент\w*|(?:передвижн\w*|мобильн\w*|сервисн\w*|слесарн\w*)\s+тележк\w*|тележк\w*\s+(?:для\s+)?мастерск\w*)\b",
        text,
    )
    if specialized_equipment:
        return _result(
            "irrelevant",
            "unrelated",
            "owner_package_33_excluded_industrial_workshop_storage_furniture",
            "equipment",
        )
    return result



def _apply_owner_package_34(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply exact owner-confirmed package 34 decisions without overriding unrelated rules."""
    text = " ".join((query or "").casefold().split())
    if not text or result.get("segment") == "brand":
        return result

    if text in OWNER_PACKAGE_34_SMALL_KITCHEN_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_34_excluded_small_kitchen_manual_bucket")
    if text in OWNER_PACKAGE_34_KITCHEN_QUALITY_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_34_excluded_generic_kitchen_quality")
    if text in OWNER_PACKAGE_34_DESK_QUALITY_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_34_excluded_digital_desktop_quality")

    exact_exclusions = {
        "рабочий стол адрес": "owner_package_34_excluded_software_desktop_navigation",
        "фото кухни телефон": "owner_package_34_excluded_ambiguous_kitchen_phone_photo",
        "где снимали кухню в москве адрес": "owner_package_34_excluded_kitchen_filming_location",
    }
    if text in exact_exclusions:
        return _result("irrelevant", "unrelated", exact_exclusions[text])

    if text == "выставка мебель 2026 москва адрес":
        return _result("relevant", "commercial_research", "owner_package_34_furniture_exhibition_commercial")

    commercial_navigation = {
        "адрес магазина фурнитуры мебели",
        "мебель москва телефон",
        "адрес выставочной мебели в москве",
        "черная кухня сайт",
        "цвет кухни сайт",
        "фабрика мебели москва адрес",
    }
    if text in commercial_navigation:
        return _result("relevant", "commercial_research", "owner_package_34_furniture_navigation_commercial")

    return result


def _apply_owner_package_35(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply exact owner decisions from package 35."""
    text = " ".join((query or "").casefold().split())
    if not text or result.get("segment") == "brand":
        return result

    if text in OWNER_PACKAGE_35_SMALL_KITCHEN_PHOTO_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_35_excluded_small_kitchen_photo_search")
    if text == "сайт хорошая кухня":
        return _result("irrelevant", "unrelated", "owner_package_35_excluded_ambiguous_good_kitchen_site")
    if text == "кухня в гостином домике":
        return _result("relevant", "commercial_research", "owner_package_35_guest_house_kitchen_commercial")
    return result



def _apply_owner_package_36(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply exact owner decisions from package 36 without blanket-excluding Avito."""
    text = " ".join((query or "").casefold().split())
    if not text or result.get("segment") == "brand":
        return result

    if text in OWNER_PACKAGE_36_AVITO_CUSTOM_MANUFACTURING_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_36_avito_custom_manufacturing_commercial", "service")
    if text in OWNER_PACKAGE_36_AVITO_ASSEMBLY_SERVICE_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_36_excluded_avito_furniture_assembly_service")
    return result


def _apply_owner_package_37(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply the 20 exact owner decisions from package 37; do not broaden them."""
    text = " ".join((query or "").casefold().split())
    if not text:
        return result
    if text in OWNER_PACKAGE_37_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_37_owner_commercial")
    if text in OWNER_PACKAGE_37_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_37_owner_informational")
    if text in OWNER_PACKAGE_37_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_37_owner_exclusion")
    return result


def _apply_owner_package_38(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply the 20 exact owner decisions from package 38; do not broaden them."""
    text = " ".join((query or "").casefold().split())
    if not text:
        return result
    if text in OWNER_PACKAGE_38_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_38_owner_commercial")
    if text in OWNER_PACKAGE_38_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_38_owner_informational")
    if text in OWNER_PACKAGE_38_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_38_owner_exclusion")
    return result

 
def _apply_owner_package_39(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply the 20 exact owner decisions from package 39; do not broaden them."""
    text = " ".join((query or "").casefold().split())
    if not text:
        return result
    if text in OWNER_PACKAGE_39_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_39_owner_commercial")
    if text in OWNER_PACKAGE_39_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_39_owner_informational")
    if text in OWNER_PACKAGE_39_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_39_owner_exclusion")
    return result



def _apply_owner_package_40(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply the 20 exact owner decisions from package 40; do not broaden them."""
    text = " ".join((query or "").casefold().split())
    if not text:
        return result
    if text in OWNER_PACKAGE_40_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_40_owner_commercial")
    if text in OWNER_PACKAGE_40_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_40_owner_informational")
    if text in OWNER_PACKAGE_40_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_40_owner_exclusion")
    return result



def _apply_owner_package_41(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply the 20 exact owner decisions from package 41; do not broaden them."""
    text = " ".join((query or "").casefold().split())
    if not text:
        return result
    if text in OWNER_PACKAGE_41_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_41_owner_commercial")
    if text in OWNER_PACKAGE_41_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_41_owner_informational")
    if text in OWNER_PACKAGE_41_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_41_owner_exclusion")
    return result


def classify_query_shadow(query: str) -> dict[str, str]:
    """Run the independent base classifier and owner packages 3–16 and 33–43 in order."""
    result = _apply_owner_package_3(query)
    result = _apply_owner_package_4(query, result)
    result = _apply_owner_package_5(query, result)
    result = _apply_owner_package_6(query, result)
    result = _apply_owner_package_7(query, result)
    result = _apply_owner_package_8(query, result)
    result = _apply_owner_package_9(query, result)
    result = _apply_owner_package_10(query, result)
    result = _apply_owner_package_11(query, result)
    result = _apply_owner_packages_12_to_16(query, result)
    result = _apply_owner_package_33(query, result)
    result = _apply_owner_package_34(query, result)
    result = _apply_owner_package_35(query, result)
    result = _apply_owner_package_36(query, result)
    result = _apply_owner_package_37(query, result)
    result = _apply_owner_package_38(query, result)
    result = _apply_owner_package_39(query, result)
    result = _apply_owner_package_40(query, result)
    result = _apply_owner_package_41(query, result)
    result = _apply_owner_package_42(query, result)
    result = _apply_owner_package_43(query, result)
    result = _apply_owner_package_44(query, result)
    result = _apply_owner_package_45(query, result)
    return _apply_owner_manual_review_closures(query, result)


def _apply_owner_package_42(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply the 20 exact owner decisions from package 42; do not broaden them."""
    text = " ".join((query or "").casefold().split())
    if not text:
        return result
    if text in OWNER_PACKAGE_42_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_42_owner_commercial")
    if text in OWNER_PACKAGE_42_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_42_owner_informational")
    if text in OWNER_PACKAGE_42_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_42_owner_exclusion")
    return result


def _apply_owner_package_43(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply the 20 exact owner decisions from package 43; do not broaden them."""
    text = " ".join((query or "").casefold().split())
    if not text:
        return result
    if text in OWNER_PACKAGE_43_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_43_owner_commercial")
    if text in OWNER_PACKAGE_43_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_43_owner_informational")
    if text in OWNER_PACKAGE_43_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_43_owner_exclusion")
    return result


def _apply_owner_package_44(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply the 50 exact owner decisions from package 44; do not broaden them."""
    text = " ".join((query or "").casefold().split())
    if not text:
        return result
    if text in OWNER_PACKAGE_44_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_44_owner_commercial")
    if text in OWNER_PACKAGE_44_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_44_owner_informational")
    if text in OWNER_PACKAGE_44_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_44_owner_exclusion")
    return result


def _apply_owner_package_45(query: str, result: dict[str, str]) -> dict[str, str]:
    text = query.casefold().replace("ё", "е").strip()
    if text in OWNER_PACKAGE_45_COMMERCIAL:
        return _result("relevant", "commercial_research", "owner_package_45_owner_commercial")
    if text in OWNER_PACKAGE_45_INFORMATIONAL:
        return _result("relevant", "informational", "owner_package_45_owner_informational")
    if text in OWNER_PACKAGE_45_EXCLUSIONS:
        return _result("irrelevant", "unrelated", "owner_package_45_owner_exclusion")
    # Owner-wide rule: standalone tabletop purchases without a metal base/support are outside the target assortment.
    tabletop = re.search(r"\bстолешниц\w*\b", text)
    explicit_absence = re.search(r"\b(?:без|отдельно)\b", text) and re.search(r"\b(?:подстоль\w*|опор\w*|нож\w*|основан\w*)\b", text)
    purchase_intent = re.search(r"\b(?:купить|куплю|заказать|закажу|приобрести|покупка)\b", text)
    metal_base_context = re.search(
        r"\bметаллическ\w*\b.{0,35}\b(?:подстоль\w*|опор\w*|нож\w*|основан\w*)\b"
        r"|\b(?:подстоль\w*|опор\w*|нож\w*|основан\w*)\b.{0,35}\bметаллическ\w*\b",
        text,
    )
    if tabletop and (explicit_absence or (purchase_intent and not metal_base_context)):
        return _result("irrelevant", "unrelated", "owner_standalone_tabletop_without_metal_supports")
    return result



def _apply_owner_manual_review_closures(query: str, result: dict[str, str]) -> dict[str, str]:
    """Apply individually confirmed closures from the manual-review queue.

    Exact owner exclusions take precedence over broad brand-name detection:
    these reviewed names were confirmed as collections/models or otherwise
    not independent furniture brands.
    """
    text = " ".join((query or "").casefold().replace("ё", "е").split())
    exact_exclusions = {
        "озон на рабочий стол": "owner_manual_review_ozon_desktop_exclusion",
        "фанта мебель сайт каталог": "owner_manual_review_furniture_collection_or_nonbrand_exclusion",
        "нортон мебель каталог официальный": "owner_manual_review_furniture_collection_or_nonbrand_exclusion",
        "долина кухни в москве официальный": "owner_manual_review_furniture_collection_or_nonbrand_exclusion",
        "долина кухни в москве официальный сайт": "owner_manual_review_furniture_collection_or_nonbrand_exclusion",
        "клод моне адрес москва кухня": "owner_manual_review_furniture_collection_or_nonbrand_exclusion",
    }
    reason = exact_exclusions.get(text)
    if reason:
        return _result("irrelevant", "unrelated", reason)
    return result
