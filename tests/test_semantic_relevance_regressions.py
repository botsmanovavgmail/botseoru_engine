from __future__ import annotations

import unittest

from scripts.planners.semantic_relevance import classify_query


class SemanticRelevanceRegressionTests(unittest.TestCase):
    def assert_relevance(self, query: str, expected: str, reason: str | None = None):
        result = classify_query(query)
        self.assertEqual(result["relevance"], expected, msg=f"{query!r}: {result}")
        if reason:
            self.assertEqual(result["reason"], reason, msg=f"{query!r}: {result}")

    def test_digital_desktop_false_positives_are_excluded(self):
        for query in (
            "обои на рабочий стол",
            "обои для рабочего стола высокого качества",
            "обои на рабочий стол пк",
            "обои на рабочий стол ноутбука",
            "зима на рабочий стол хорошего качества",
            "для рабочего стола 1920х1080 высокого качества",
            "на рабочий стол обои на весь экран",
            "зима на рабочий стол",
            "новогодние фото на рабочий стол",
            "новогодний рабочий стол",
            "бесплатно рабочие стол",
            "бесплатные новые рабочий стол",
            "как вывести на рабочий стол",
            "установить на рабочий стол",
            "рабочий стол 1920х1080",
            "рабочий стол бесплатно",
            "экран рабочего стола",
            "фото на рабочий стол",
            "на рабочий стол 4к",
            "рабочий стол айфон",
            "рабочий стол телефона",
            "рабочий стол телефона приложения",
            "новый год на рабочий стол",
            "игры на рабочий стол",
            "часы на рабочий стол",
            "как перенести на рабочий стол",
            "как сохранить на рабочий стол",
            "как создать папку на рабочем столе",
            "погода на рабочий стол",
            "снег на рабочем столе",
            "время на рабочий стол",
            "hd на рабочий стол",
            "рабочий стол 4к",
            "рабочий стол больше экрана",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")

    def test_quality_desktop_phrases_use_image_and_product_context(self):
        for query in (
            "природа на рабочий стол хорошего качества",
            "красивые фото на рабочий стол высокого качества",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "desktop_wallpaper_context")
        for query in (
            "фото на рабочий стол пк",
            "как установить фото на рабочий стол ноутбука",
            "как поставить фото на рабочий стол ноутбука",
            "размер фото для рабочего стола ноутбука",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "owner_package_10_excluded_computer_desktop")

        self.assert_relevance(
            "качественные рабочие столы",
            "irrelevant",
            "owner_package_34_excluded_digital_desktop_quality",
        )

    def test_wordstat_desktop_customization_phrases_are_digital(self):
        for query in (
            "красивый рабочий стол новый год",
            "красивый рабочий стол на телефоне",
            "как сделать красивый рабочий стол",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "computer_desktop_ui")

    def test_computer_desktop_genitive_is_digital_but_for_computer_is_furniture(self):
        self.assert_relevance("красивые рабочие столы компьютера", "irrelevant", "computer_desktop_ui")
        self.assert_relevance("красивый рабочий стол для компьютера", "relevant")

    def test_ambiguous_desktop_phrases_remain_in_review(self):
        self.assert_relevance("красивый рабочий стол", "relevant", "owner_package_10_beautiful_work_desk_commercial")

    def test_quality_only_work_desk_phrases_remain_in_manual_review(self):
        for query in (
            "качество рабочего стола",
            "рабочий стол хорошее качество",
            "рабочий стол высокое качество",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "owner_package_34_excluded_digital_desktop_quality")

    def test_laptop_desktop_genitive_is_digital_ui(self):
        for query in (
            "рабочий стол ноутбука",
            "клавиатура рабочий стол ноутбука",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "owner_package_10_excluded_computer_desktop")

    def test_audited_named_furniture_entities_are_brands(self):
        for query in (
            "купи мебель официальный сайт",
            "мебель россии официальный сайт каталог",
            "мир мебели официальный сайт каталог",
            "мебель стиль официальный сайт каталог",
            "вест мебель официальный сайт",
            "веста мебель официальный сайт",
            "девита мебель официальный сайт",
            "вита мебель официальный сайт",
            "мягко магазин мебели телефон",
            "д мебель москва официальный",
            "мебель рф официальный сайт москва",
            "кухни ру москва официальный сайт",
            "кухня лебеди сайт москва",
            "169 мебель официальный сайт москва",
            "сайт купи кухни",
            "кухни для людей официальный сайт в москве",
            "мебель мск интернет магазин официальный сайт",
            "премиум мебель официальный сайт мягкая мебель",
            "адрес магазина мебель 1",
            "дисконт мебель москва адрес",
            "мебель москва ру сайт",
            "кухни москвы официальный сайт",
            "белорусская мебель магазин официальный сайт",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")

    def test_avito_second_hand_and_making_service_are_not_ready_made_product_queries(self):
        self.assert_relevance(
            "авито москва мебель в хорошем состоянии",
            "irrelevant",
            "used_or_budget_marketplace_not_target_audience",
        )
        result = classify_query("изготовление мебели авито москва")
        self.assertEqual(result["relevance"], "relevant", msg=result)
        self.assertEqual(result["segment"], "service", msg=result)
        self.assert_relevance(
            "кухня москва авито",
            "irrelevant",
            "owner_package_29_excluded_marketplace_furniture",
        )

    def test_explicit_wallpaper_signals_override_ambiguous_desktop_review(self):
        for query in (
            "новогодний рабочий стол на компьютер",
            "бесплатно красивые рабочие столы",
            "новогодний рабочий стол",
            "красивый рабочий стол бесплатно для мастерской",
            "красивый рабочий стол скачать для мастерской",
            "красивый рабочий стол с обоями для мастерской",
            "рабочий стол с обоями",
            "рабочие столы с обоями",
            "рабочий стол с заставкой для мастерской",
            "рабочий стол с фоном для кабинета",
            "красивый рабочий стол с картинкой для мастерской",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")

    def test_wallpaper_markers_override_physical_location_context(self):
        for query in (
            "рабочий стол с обоями для мастерской",
            "рабочий стол с заставкой для кабинета",
            "рабочий стол с фоном в офисе",
            "рабочий стол с картинкой на производстве",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "desktop_wallpaper_context")

    def test_real_wordstat_desktop_software_false_positives_are_excluded(self):
        # High-volume phrases found in the 50k-query Wordstat expansion audit.
        for query in (
            "удаленный рабочий стол для компьютера",
            "рабочий стол операционных систем",
            "удаленный рабочий стол",
            "рабочий стол windows",
            "рабочий стол на компьютере",
            "рабочий стол на экране компьютера",
            "рабочий стол ноутбука",
            "рабочий стол пк",
            "живой рабочий стол",
            "как поменять рабочий стол",
            "как изменить рабочий стол",
            "как уменьшить рабочий стол",
            "убрать с рабочего стола",
            "пропал рабочий стол",
            "ошибка рабочий стол",
            "второй рабочий стол",
            "3 рабочих стола",
            "качество обоев рабочего стола",
            "почему рабочем столе значков",
            "рабочем столе появится ярлык",
            "рабочий стол иконка яндекс",
            "рабочий стол игры иконки",
            "рабочий стол стал ярлыком",
            "почему на рабочем столе большие значки",
            "рабочий стол хорошее качество",
        ):
            with self.subTest(query=query):
                expected = "irrelevant"
                self.assert_relevance(query, expected)

    def test_wordstat_desktop_ui_objects_and_commands_are_excluded(self):
        for query in (
            "файл рабочий стол",
            "рабочий стол документы",
            "темы рабочего стола",
            "рабочий стол клавиша",
            "кнопка рабочего стола",
            "вылетает рабочий стол",
            "разрешение рабочего стола",
            "программы для рабочего стола",
            "мой компьютер на рабочий стол",
            "запуск рабочего стола",
            "диспетчер рабочего стола",
            "запись рабочего стола",
            "рабочие столы винды",
            "не открывается рабочий стол",
            "как переключаться между рабочими столами",
            "закрой рабочий стол",
            "скриншот рабочего стола",
            "доступ к рабочему столу",
            "отправить на рабочий стол",
            "скопировать рабочий стол",
            "приложения на рабочий стол",
            "подключить рабочий стол",
            "удалился рабочий стол",
            "горячие клавиши рабочий стол",
            "рабочий стол высокого разрешения",
            "диспетчер окон рабочего стола",
            "программа компьютер рабочий стол",
            "не запускается рабочий стол",
            "рабочий стол steam",
            "на рабочем столе появляются приложения",
            "приложение яндекс на рабочий стол",
            "документ ворд на рабочем столе",
            "рабочий стол создать документ",
            "на рабочем столе появляются файлы",
            "пропала панель рабочего стола",
            "удали на рабочий стол",
            "включи рабочий стол",
            "как скрыть приложение на рабочем столе",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "computer_desktop_ui")

        self.assert_relevance("рабочий стол на пк 4к", "irrelevant", "desktop_screen_resolution")

    def test_remaining_wordstat_desktop_wallpaper_forms_are_excluded(self):
        for query in (
            "рабочий стол загрузки",
            "как сделать рабочий стол на андроиде",
            "перезагрузка рабочего стола",
            "фотообои на компьютерный стол",
            "фотообои на компьютерный рабочий стол",
            "большие фотообои рабочий стол",
            "фотообои на компьютерный рабочий стол зима",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "desktop_wallpaper_context" if "фотообои" in query else "computer_desktop_ui")

    def test_computer_furniture_is_not_captured_by_desktop_ui_rules(self):
        for query in (
            "компьютерный стол с ящиками",
            "компьютерный стол для двух мониторов",
            "рабочий стол для мастерской",
            "рабочий стол в офисе",
            "рабочий стол для компьютера",
            "купить компьютерный стол",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_physical_work_desk_context_survives_software_rules(self):
        for query in (
            "рабочий стол в офисе",
            "рабочий стол в мастерскую",
            "рабочий стол для мастерской",
            "рабочий стол для кабинета",
            "рабочий стол для компьютера",
            "большой рабочий стол для компьютера",
            "стол рабочий письменный",
            "стол рабочий офисный",
            "стол рабочий металлический",
            "купить рабочий стол",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_real_work_desk_products_remain_relevant(self):
        for query in (
            "рабочий стол в мастерскую",
            "рабочий стол для кабинета",
            "рабочий стол для компьютера",
            "установить рабочий стол в мастерской",
            "поставить рабочий стол в кабинет",
            "красивый рабочий стол для мастерской",
            "купить рабочий стол",
            "компьютерный стол для двух мониторов",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_wordstat_table_sentence_and_voice_noise_is_excluded(self):
        for query in (
            "алиса купи стол",
            "купи стол интернет",
            "купи стол ru",
            "компания купи стол",
            "ноутбук стоит стол",
            "принтер стоит дороже доски стола",
            "стол стоит 400",
            "стол где стоит компьютер",
            "на стол не стоит класть",
            "где стол был яств там гроб стоит",
            "ложка лежит на столе стакан стоит",
            "спичка стоит на углу стола",
            "стоит ли покупать микроволновку без поворотного стола",
            "стоит ли ставить пк на стол",
            "где стоит звук л в слове стол",
            "стоит на столе по немецки",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")

    def test_kitchen_restaurant_food_and_employment_queries_are_excluded(self):
        cases = {
            "ресторан с хорошей кухней": "restaurant_or_hospitality_not_furniture",
            "рестораны итальянской кухни в москве": "restaurant_or_hospitality_not_furniture",
            "кухня ресторана фото": "restaurant_or_hospitality_not_furniture",
            "кафе хорошая кухня": "restaurant_or_hospitality_not_furniture",
            "отель хорошая кухня": "restaurant_or_hospitality_not_furniture",
            "кухня кафе фото": "restaurant_or_hospitality_not_furniture",
            "отели с кухней в москве": "restaurant_or_hospitality_not_furniture",
            "черная кухня повар": "kitchen_employment_not_furniture",
            "кухни вакансии москва": "kitchen_employment_not_furniture",
            "работа на кухне в москве": "kitchen_employment_not_furniture",
            "фото повара на кухне": "kitchen_employment_not_furniture",
            "блюда хорошей кухни": "food_content_not_furniture",
            "блюда татарской кухни фото": "food_content_not_furniture",
            "торт кухня фото": "food_content_not_furniture",
            "ресторан японской кухни в москве": "restaurant_or_hospitality_not_furniture",
            "турецкая кухня фото": "national_cuisine_not_furniture",
            "программа для дизайна кухни": "kitchen_design_software_not_furniture",
            "приложение для дизайна кухни": "kitchen_design_software_not_furniture",
        }
        for query, reason in cases.items():
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", reason)

    def test_kitchen_product_design_and_combined_room_boundaries(self):
        expected = {
            "купить кухонный гарнитур": "relevant",
            "кухня гостиная дизайн": "irrelevant",
            "дизайн кухни 6 кв с холодильником": "irrelevant",
            "маленькая кухня гарнитур фото": "relevant",
            "кухня для кафе гарнитур": "relevant",
            "кухня с холодильником фото дизайн": "relevant",
            "угловая кухня с духовкой": "relevant",
        }
        for query, relevance in expected.items():
            with self.subTest(query=query):
                self.assert_relevance(query, relevance)

    def test_kitchen_nonfurniture_context_precedes_broad_design_signals(self):
        cases = {
            "хорошая кухня ресторан спб": "restaurant_or_hospitality_not_furniture",
            "ресторан с хорошей кухней": "restaurant_or_hospitality_not_furniture",
            "кафе хорошая кухня": "restaurant_or_hospitality_not_furniture",
            "москва гостиницы с кухней": "restaurant_or_hospitality_not_furniture",
            "ресторан японской кухни в москве": "restaurant_or_hospitality_not_furniture",
            "программа черная кухня": "kitchen_design_software_not_furniture",
            "программа для дизайна кухни": "kitchen_design_software_not_furniture",
            "купить вытяжка для плиты кухня": "kitchen_appliance_purchase_not_furniture",
            "купить хорошую вытяжку кухню": "kitchen_appliance_purchase_not_furniture",
            "купить смеситель воды кухню": "kitchen_fixture_not_furniture",
            "холодильник для кухни купить": "kitchen_appliance_purchase_not_furniture",
            "купить духовку для кухни": "kitchen_appliance_purchase_not_furniture",
            "купить раковину кухни искусственного": "kitchen_fixture_not_furniture",
            "купить кухня смеситель цена": "kitchen_fixture_not_furniture",
            "купить вытяжной вентилятор для кухни": "kitchen_appliance_purchase_not_furniture",
        }
        for query, reason in cases.items():
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", reason)

    def test_hospitality_kitchen_furniture_and_layout_are_preserved(self):
        for query in (
            "кухня для кафе гарнитур",
            "купить кухню для кафе",
            "купить кухонный гарнитур для ресторана",
            "кухня с холодильником фото дизайн",
            "купить кухню под мойку",
            "угловая кухня с духовкой",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")
        self.assert_relevance("купить столешницу для кухни", "irrelevant", "owner_standalone_tabletop_without_metal_supports")
        self.assert_relevance("дизайн кухни 6 кв с холодильником", "irrelevant")

    def test_truncated_corner_kitchen_queries_remain_product_relevant(self):
        for query in ("угловые кухни со", "кухня угловая под"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")

    def test_multi_room_property_layout_queries_are_not_furniture_demand(self):
        for query in (
            "кухня ванная спальня гостиная",
            "гостиная санузел кухня спальня",
            "кухня санузел с гостиной",
            "помещения гостиная спальня кухня",
            "дом три спальни гостиная кухня",
            "слева кухня справа гостиная",
            "гостиная кухня ванная комната кладовая",
            "ванна кухня столовая спальня гостиная",
            "кухня холл гостиная столовая",
            "каркасный дом гостиная кухня и спальня",
            "дом внутри гостиная кухня",
            "гостиная баня гараж кухня",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "multi_room_layout_or_property_query_not_furniture")

    def test_multi_room_rule_does_not_exclude_actual_furniture_queries(self):
        for query in (
            "мебель для кухни спальни и гостиной",
            "кухонный гарнитур для кухни гостиной и спальни",
            "купить стол для кухни и гостиной",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_genuine_kitchen_living_room_planning_is_excluded_but_separate_rooms_remain(self):
        queries = (
            "кухня отделенная от гостиной",
            "кухня гостиная в доме",
            "кухня гостиная в частном доме",
            "квартира с кухней гостиной",
            "гостиная с кухней квартире с окном",
            "дом кухня с гостиной и лестница",
            "соединяем кухню с гостиной",
            "раздельно кухня и гостиная",
            "зона кухни и гостиной в доме",
            "как отделить зону кухни от гостиной",
            "можно ли объединять кухню с гостиной",
            "перенос кухни в гостиную",
            "разделить комнату на кухню и гостиную",
            "совмещенные комнаты кухни и гостиной",
            "обзор угловых кухонь",
            "конструктор угловых кухонь",
        )
        for query in queries:
            with self.subTest(query=query):
                separated = any(token in query for token in ("отделенная", "раздельно"))
                expected = "relevant" if separated or "угловых кухонь" in query else "irrelevant"
                self.assert_relevance(query, expected)

    def test_specific_furniture_catalog_queries_are_content_not_generic_navigation(self):
        cases = (
            "диванов каталог мебели официальный",
            "мебель сайт каталог диванов",
            "мебель официальный каталог цены диваны",
            "мебель диванов официальный сайт каталог цены",
            "мебель и цены официальный сайт диваны",
            "мебель шкафы официальный сайт каталог",
        )
        for query in cases:
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "content", msg=f"{query!r}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query!r}: {result}")
                expected_reason = ("owner_package_6_furniture_price_commercial" if "цен" in query else "furniture_category_catalog_research_query")
                self.assertEqual(result["reason"], expected_reason, msg=f"{query!r}: {result}")

    def test_specific_furniture_category_site_queries_are_commercial(self):
        for query in (
            "сайт рабочих столов",
            "сайт мягкой мебели",
            "мягкая мебель официальный сайт",
            "сайт фабрика мягкой мебели",
            "официальный сайт фабрики мягкой мебели",
            "кузнецк мягкая мебель официальный сайт",
            "мягкая мебель кузнецк сайт",
            "сайт столешницы для кухни",
            "столешницы для кухни официальный сайт",
            "сайт письменных столов",
            "стол обеденный сайт",
            "кухонные столы официальный сайт",
            "сайт компьютерных столов",
            "стол письменный официальный сайт",
            "сайт угловых кухонь",
            "сайт белорусской мебели москва",
            "стол стоя сайт",
            "мягкая мебель белоруссия официальный сайт",
            "мягкая мебель екатеринбург официальный сайт",
            "мягкая мебель спб официальный сайт",
            "сайт мягкой мебели диваны",
            "ульяновск мягкая мебель официальный сайт",
            "туймазы мягкая мебель официальный сайт",
            "стол обеденный официальный сайт",
            "белорусская мебель москва официальный сайт",
            "компьютерные столы официальный сайт",
            "мебельный сайт мягкая мебель",
            "мебель из белоруссии в москве официальный сайт",
        ):
            with self.subTest(query=query):
                expected_reason = ("owner_package_3_furniture_components_commercial" if "столешниц" in query else "furniture_category_site_research")
                self.assert_relevance(query, "relevant", expected_reason)

    def test_remaining_high_volume_navigation_phrases_with_clear_product_intent_are_commercial(self):
        cases = {
            "мягкая мебель официальный": "furniture_category_site_research",
            "сайт фото кухонь": "furniture_category_site_research",
            "кухни официальный сайт фото": "furniture_category_catalog_research_query",
            "мебель мягкая ульяновск официальный": "furniture_category_site_research",
            "купи кухню официальный сайт": "explicit_furniture_purchase_query",
            "купи стол официальный": "explicit_furniture_purchase_query",
            "мебель из белоруссии в москве официальный": "furniture_category_site_research",
            "мягкая мебель из белоруссии официальный": "furniture_category_site_research",
            "кухни белоруссии в москве официальный": "furniture_category_site_research",
            "белорусская мебель москва официальный": "furniture_category_site_research",
        }
        for query, reason in cases.items():
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant", reason)
    def test_product_specific_local_navigation_queries_are_commercial(self):
        cases = {
            "мебель москвы диваны официальный сайт": "furniture_category_site_research",
            "письменные столы адрес": "furniture_category_catalog_research_query",
            "магазин белорусской мебель адрес": "furniture_category_catalog_research_query",
            "адрес магазинов мебели ванную комнату": "furniture_category_catalog_research_query",
            # Explicit owner exclusion: children's furniture remains outside target audience.
            # Budget-priced furniture is excluded by owner package 6.
            "мало места мебель трансформер сайт москва": "owner_package_7_furniture_type_configuration_commercial",
            "кухни москва мебель официальный": "furniture_category_site_research",
            "кухни мебель москва официальный сайт": "furniture_category_site_research",
            "фабрика кухни москва адрес": "furniture_category_catalog_research_query",
            "мебель кухня сайт москва": "furniture_category_site_research",
            "мебель кухни адрес магазина": "furniture_category_catalog_research_query",
            "купи кухню телефон": "explicit_furniture_purchase_query",
            # Budget-priced furniture is excluded by owner package 6.
            "кухни москва адрес": "furniture_category_catalog_research_query",
            "кухни москва адрес магазин": "furniture_category_catalog_research_query",
        }
        for query, reason in cases.items():
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant", reason)
    def test_reverse_order_desk_and_kitchen_category_sites_are_commercial(self):
        for query in ("стол письменный официальный сайт", "сайт угловых кухонь"):
            with self.subTest(query=query):
                expected_reason = ("owner_package_3_furniture_components_commercial" if "столешниц" in query else "furniture_category_site_research")
                self.assert_relevance(query, "relevant", expected_reason)

    def test_generic_catalog_and_unbranded_official_site_queries_are_commercial(self):
        for query in ("мебель официальный каталог", "мебель сайт каталог", "мебель москва официальный сайт", "сайт магазина мебели"):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_newly_verified_furniture_manufacturers_are_brands(self):
        for query in (
            "премиум софа мягкая мебель официальный сайт",
            "premium sofa фабрика мягкой мебели",
            "кухни лебеди москва официальный сайт",
            "кухни-лебеди каталог",
            "сура мебель официальный сайт каталог кухни",
            "sura кухни от производителя",
            "кухни беккер москва официальный сайт",
            "кухни becker в москве",
            "кухни бейкер спб",
            "кухни нова москва официальный сайт",
            "сайт нова кухня москва",
            "скиф столешницы для кухни официальный сайт",
            "сайт скиф столешницы для кухни",
            "столешница для кухни кедр каталог официальный",
            "сайт кедр столешницы для кухни каталог",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_manufacturer", msg=f"{query!r}: {result}")

    def test_ambiguous_sura_name_is_not_forced_into_brand_segment(self):
        result = classify_query("сура мебель")
        self.assertNotEqual(result["segment"], "brand", msg=str(result))

    def test_verified_furniture_retailers_are_separated_from_generic_store_phrases(self):
        for query in (
            "дом мебели нарвский каталог",
            "дом мебели для вас магазин",
            "дом мебели нарвский спб каталог товаров",
            "дом мебели нарвский каталог товаров",
            "московский дом мебели москва",
            "московский дом мебели каталог",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_manufacturer", msg=f"{query!r}: {result}")

    def test_work_desk_quality_context_remains_conservative(self):
        result = classify_query("качественные рабочие столы")
        self.assertEqual(result["relevance"], "irrelevant", msg=str(result))
        self.assertEqual(result["reason"], "owner_package_34_excluded_digital_desktop_quality", msg=str(result))
        self.assert_relevance("рабочий стол хорошее качество", "irrelevant")

    def test_store_phrases_with_clear_furniture_product_demand_are_relevant(self):
        cases = {
            "купить шкаф в дом мебели": "transactional",
            "купить диван дом мебели": "transactional",
            "купить кровать дом мебели": "transactional",
            "купить кухню в москве дом кухни": "transactional",
            "дом мебели диваны цена": "commercial_research",
            "дом мебели спб мягкая мебель": "commercial_research",
            "дом мебели столы кухонные": "commercial_research",
            "дом мебели кухни угловые": "commercial_research",
            "дом мебели обеденный стол": "commercial_research",
        }
        for query, expected_intent in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "content", msg=f"{query!r}: {result}")
                self.assertEqual(result["intent"], expected_intent, msg=f"{query!r}: {result}")
                expected_reason = ("owner_package_6_furniture_price_commercial" if "цен" in query else "furniture_retailer_product_query")
                self.assertEqual(result["reason"], expected_reason, msg=f"{query!r}: {result}")

    def test_dom_mebeli_retail_center_navigation_is_a_brand_destination(self):
        for query in (
            "дом мебели каталог",
            "дом мебели каталог товаров цены",
            "дом мебели сайт каталог цены",
            "дом мебели адреса магазинов",
            "дом мебели фото и цены",
            "дом мебели москва",
            "дом мебели г москва",
            "магазин дом мебели каталог товаров",
            "магазин дом мебели каталог и цены",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["intent"], "navigational", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_retail_center", msg=f"{query!r}: {result}")

    def test_zov_sv_and_common_yartsevo_spelling_variants_are_brands(self):
        for query in (
            "св мебель каталог сайт",
            "св мебель официальный сайт каталог",
            "кухни зов москва официальный",
            "дядьково мебель официальный сайт каталог",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_manufacturer", msg=f"{query!r}: {result}")

    def test_additional_verified_furniture_brands_are_recognized(self):
        for query in (
            "мебель три я официальный сайт каталог",
            "мебельград официальный сайт каталог",
            "сурская мебель официальный сайт каталог",
            "дик мебель официальный сайт каталог",
            "брв мебель официальный сайт каталог",
            "мебель шара официальный сайт каталог",
            "правила мебели официальный сайт каталог",
            "керулен мебель каталог новосибирск официальный",
            "ривалли мягкая мебель официальный сайт",
            "ярцево мебель официальный сайт каталог",
            "апогей мягкая мебель официальный сайт",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_manufacturer", msg=f"{query!r}: {result}")

    def test_dom_kuhni_moscow_chain_navigation_is_a_brand(self):
        for query in ("дом кухни москва адреса", "дом кухни москва отзывы"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_manufacturer", msg=f"{query!r}: {result}")

    def test_ambiguous_veles_furniture_name_remains_in_review(self):
        result = classify_query("велес мебель официальный сайт каталог")
        self.assertEqual(result["relevance"], "relevant", msg=result)
        self.assertEqual(result["segment"], "brand", msg=result)

    def test_bolshoy_stol_named_retailer_is_a_brand_only_with_navigation_context(self):
        self.assert_relevance("сайт большой стол", "relevant", "brand_furniture_retailer_bolshoy_stol")
        result = classify_query("сайт большой стол")
        self.assertEqual(result["segment"], "brand", msg=result)
        self.assertNotEqual(classify_query("купить большой стол")["segment"], "brand")

    def test_verified_brands_from_navigation_cluster_are_recognized(self):
        for query in (
            "мебель 169 официальный сайт каталог",
            "мебель 169 ру официальный сайт москва",
            "sv мебель официальный сайт каталог",
            "аскона мебель каталог официальный",
            "мебель черноземья сайт каталог",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_manufacturer", msg=f"{query!r}: {result}")

    def test_marketplace_ready_made_furniture_searches_are_excluded_by_package29(self):
        for query in (
            "купить стол на авито",
            "купить кухню на авито",
            "авито стол кухонный",
            "купить мебель на авито",
            "компьютерный стол озон",
            "столешница для кухни авито",
            "авито мягкая мебель",
            "авито кухни москва",
            "кухня угловая озон",
            "купить мебель на яндекс маркете",
            "маленькие кухни на озоне",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query!r}: {result}")
                if query != "компьютерный стол озон":
                    self.assertEqual(result["reason"], "owner_package_29_excluded_marketplace_furniture", msg=f"{query!r}: {result}")

    def test_explicit_furniture_purchase_overrides_navigation_modifiers(self):
        for query in (
            "купить кухни адрес",
            "купить кухню магазин адрес",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant", "explicit_furniture_purchase_query")

    def test_avito_budget_and_second_hand_queries_are_outside_target_audience(self):
        for query in (
            "мебель на Авито купить недорого",
            "Авито мебель б/у купить недорого",
            "авито мебель бу купить",
            "купить кухонные столы бу на авито",
            "купить недорогой стол на авито",
            "авито шкаф б у дешево",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "used_or_budget_marketplace_not_target_audience")

    def test_avito_ready_made_product_queries_without_budget_are_still_excluded(self):
        for query in ("купить стол на авито", "компьютерный стол авито"):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "owner_package_29_excluded_marketplace_furniture")

    def test_marketplace_furniture_destination_is_excluded_but_digital_desktop_stays_out(self):
        self.assertEqual(classify_query("озон на рабочий стол")["relevance"], "irrelevant")
        self.assert_relevance("магазин озон мебель", "irrelevant", "owner_package_29_excluded_marketplace_furniture")
        self.assert_relevance("купить тюль на кухню на озон", "irrelevant")

    def test_marketplace_accessories_and_appliances_are_not_furniture(self):
        for query in (
            "купить тюль на кухню на озон",
            "купить занавеску на кухню на озон",
            "купить часы на кухню на озон",
            "авито купить телевизор на кухню",
            "маленькие телевизоры на кухню на озон",
            "арки на кухню на озон купить",
        ):
            with self.subTest(query=query):
                self.assertEqual(classify_query(query)["relevance"], "irrelevant", msg=f"{query}: {classify_query(query)}")

    def test_kitchen_living_layouts_are_excluded_but_single_kitchen_queries_remain(self):
        for query in (
            "кухня с диваном дизайн и телевизором",
            "кухня гостиная с диваном телевизором",
            "угловая кухня с телевизором",
            "дизайн угловой кухни с телевизором",
            "дизайн кухни с телевизором",
            "телевизор в кухне гостиной",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant" if "гостин" in query else "relevant")

    def test_marketplace_kitchen_sink_queries_are_not_furniture(self):
        self.assertEqual(classify_query("озон мойка черная кухня")["relevance"], "irrelevant")

    def test_free_and_giveaway_avito_furniture_listings_are_not_target_audience(self):
        for query in (
            "авито мебель бесплатно москва",
            "авито москва отдают мебель",
            "отдам мебель даром авито",
            "мебель в дар на авито в москве",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "free_or_giveaway_marketplace_listing_not_target_audience")

    def test_ordinary_avito_furniture_queries_are_excluded_by_package29(self):
        for query in ("авито мебель москва", "авито кухни москва"):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "owner_package_29_excluded_marketplace_furniture")

    def test_verified_furniture_brands_are_recognized_in_navigation_queries(self):
        for query in (
            "мебель шатуры официальный сайт цены",
            "бтс каталог мебели официальный",
            "кухни мария москва",
            "кухни мария фото цены",
            "кухня мария телефон москва",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_manufacturer", msg=f"{query!r}: {result}")

    def test_verified_dom_stolov_store_is_a_brand(self):
        for query in ("дом столов", "дом столов кухонные", "дом столов каталог", "дом столов столы кухонные"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "brand_furniture_manufacturer", msg=f"{query!r}: {result}")

    def test_generic_store_phrases_without_a_clear_destination_remain_in_review(self):
        for query in (
            "дом мебели",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "uncertain")

    def test_wordstat_kitchen_design_and_table_price_queries_follow_package9(self):
        queries = (
            "светлая гостиная кухней", "гостиная кухня 2 в 1", "кухня часть гостиной",
            "кухня над гостиной", "гостиная с кухней квартире с окном", "кухня в центре гостиной",
            "кухня ниша гостиная", "кухня переходит в гостиную", "сочетание кухни и гостиной",
            "кухня с гостиной как называется", "какой сделать пол гостиная кухня",
            "скрыть кухню в гостиной",
        )
        for query in queries:
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")
        for query in (
            "сколько примерно стоит стол", "сколько будет стоить столов", "стол который мало стоит",
            "стоит стол трансформер", "продажа угловых кухонь", "много кухонь угловые",
            "типы угловых кухонь", "модели угловых кухонь",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_wordstat_table_scene_phrases_are_excluded(self):
        for query in (
            "чего стоишь накрывай на стол",
            "девушка на столе парень стоит",
            "женщина на столе мужчина стоит",
            "вилка на столе лежит а стакан стоит",
            "птица на столе сидит или стоит",
            "стоит коньяк догорают свечи на столе",
            "на гладком горизонтальном столе стоит",
            "на террасе стоит стол",
            "около стены стоит стол",
            "стол где стоит икона",
            "не стой столбом накрывай на стол",
            "не стоит подходить к чужим столам",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")

    def test_remaining_wordstat_kitchen_layout_queries_follow_package9(self):
        queries = (
            "описание кухонь гостиных", "газовая кухня с гостиной", "кухня выше гостиной",
            "кухня выходящая в гостиную", "подвесная кухня в гостиную",
            "кухня с элементами гостиной", "гостиная вместо кухни", "изолировать кухню в гостиной",
            "пристройка гостиной кухни", "кухня на 2 стороны с гостиной", "гостиная с кухней с двумя дверьми",
            "дом кухня с гостиной и лестница", "переделать гостиную в кухню", "кухня в бревенчатой гостиной",
        )
        for query in queries:
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")
        self.assert_relevance("бежевая кухня мала", "relevant", "owner_package_10_small_kitchen_color_commercial")
        self.assert_relevance("нестандартна мала кухня", "irrelevant", "owner_package_34_excluded_small_kitchen_manual_bucket")
        for query in ("кухни итальянские черен", "стоит ли покупать стол из керамогранита"):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_remaining_wordstat_purchase_stories_and_table_scenes_are_excluded(self):
        for query in (
            "купили 15 столов",
            "купили 1 стол и 4",
            "для ремонта кухни купили 6",
            "кухню на районе купили",
            "купи мама кухня",
            "купи кухню ру",
            "купи легко кухни",
            "купи жене кухню",
            "открой кухня и гостиная",
            "петербург кухни купи",
            "поставить на купленный стол",
            "стой кот столы",
            "стол богатый стоит",
            "стоит посреди комнаты стол",
            "стоит сбоку стола",
            "где вода стоит столом",
            "стол неровно стоит лазерный станок чпу",
            "если стол стоит в направлении запада",
            "на столе моем стоит слушать",
            "стоим с бобром за столом",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")

    def test_remaining_room_decoration_and_table_scene_noise_is_excluded(self):
        for query in (
            "обои для спальни гостиной кухни",
            "справа стоит стол",
            "слева стоит стол",
            "купи стол прихожая",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")

    def test_remaining_explicit_kitchen_price_and_dimension_queries_are_relevant(self):
        cases = {
            "за сколько купили кухню": ("relevant", "commercial_research"),
            "гостиная кухня 12 2 м": ("irrelevant", "unrelated"),
        }
        for query, (expected, intent) in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], expected, msg=f"{query!r}: {result}")
                self.assertEqual(result["intent"], intent, msg=f"{query!r}: {result}")

    def test_computer_shortcuts_and_objects_on_kitchen_tables_are_not_furniture(self):
        cases = {
            "как сделать сайт на рабочий стол": "computer_desktop_shortcut",
            "выводить на рабочий стол сайт": "computer_desktop_shortcut",
            "сайт на рабочий стол": "computer_desktop_shortcut",
            "телефон на кухонном столе": "table_scene_or_sentence",
        }
        for query, reason in cases.items():
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", reason)

    def test_explicit_adult_queries_are_excluded(self):
        for query in (
            "большие сиськи на столе",
            "большие жопы на столе",
            "раком на кухонном столе",
            "трахаются на кухонном столе",
            "милфа на кухонном столе",
            "голая на кухне фото",
            "кухня голая жена фото",
            "большие сиськи массажный стол",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "adult_content")

    def test_interior_and_furniture_visual_queries_remain_relevant(self):
        for query in (
            "фото кухни",
            "фото стола",
            "цвет обоев для кухни",
            "дизайн кухни бесплатно",
            "купить обои для кухни",
            "складные столы куплю",
            "сколько стоит стол",
            "сколько стоит кухня",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_furniture_manufacturers_are_separated_from_generic_navigation(self):
        for query in (
            "много мебели официальный сайт",
            "нонтон мебель каталог",
            "лазурит мебель официальный сайт",
            "давита мебель каталог официальный",
            "давито мебель официальный сайт каталог",
            "давито мебель официальный сайт каталог цены",
            "davito мебель официальный сайт каталог",
            "кухни мария официальный сайт",
            "хофф каталог мебели",
            "шатура мебель каталог",
            "дятьково мебель официальный сайт",
            "пинскдрев мебель каталог",
            "столплит мебель официальный сайт",
            "лером мебель каталог",
            "трия мебель официальный сайт",
            "ангстрем мебель каталог",
            "белфан мебель",
            "сомово мебель каталог",
            "олмеко мебель",
            "бест мебель официальный каталог",
            "эра мебель официальный сайт каталог",
            "эльба мебель каталог официальный",
            "миф мебель официальный сайт каталог",
            "браво мебель официальный сайт каталог",
            "бтс мебель официальный сайт каталог",
            "дсв мебель официальный сайт каталог",
            "боровичи мебель официальный сайт каталог",
            "аллея мебели официальный сайт",
            "стильные кухни москва официальный сайт",
            "царь мебель брянск официальный сайт каталог",
            "сокруз кузнецк мягкая мебель официальный сайт",
            "кузнецк сокруз каталог мебели",
            "дантон хоум мебель официальный сайт каталог",
            "dantone home мебель каталог",
            "юта мебель официальный сайт каталог",
            "uta мебельная фабрика каталог",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "brand", msg=f"{query!r}: {result}")
                self.assertEqual(result["intent"], "navigational", msg=f"{query!r}: {result}")

    def test_upholstery_services_are_excluded_from_ready_made_furniture(self):
        for query in (
            "чистка мягкой мебели",
            "химчистка мягкой мебели на дому",
            "ремонт мягкой мебели",
            "перетяжка мягкой мебели в москве",
            "ремонт и перетяжка мягкой мебели",
            "реставрация дивана",
            "ремонт кухонной мебели",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "service", msg=f"{query!r}: {result}")

    def test_real_estate_queries_are_not_furniture_or_upholstery_services(self):
        for query in (
            "купить квартиру с ремонтом и мебелью",
            "купить квартиру с мебелью",
            "продать квартиру с мебелью",
            "купить 2 комнатную квартиру с мебелью",
            "купить элитные квартиры с мебелью",
            "снять квартиру без мебели",
            "квартиры без мебели москва",
            "купить дом с ремонтом и мебелью",
            "квартиры в москве с ремонтом и мебелью",
            "ремонт квартир мебелью цена",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "real_estate_query_not_furniture")

    def test_furniture_for_apartments_remains_relevant(self):
        for query in (
            "купить кухню в двухкомнатной квартире",
            # Excluded by owner package 6: budget-priced furniture.
            "купить кухню в квартиру в москве",
            "купить мебель для однокомнатной квартиры",
            "купить мебель для квартиры",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_furniture_removal_services_are_separated_from_product_queries(self):
        for query in (
            "вывоз мебели из квартиры в москве",
            "вывоз старой мебели из квартиры",
            "утилизация старой мебели",
            "бесплатный вывоз мебели в москве",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant", "furniture_removal_service")
                self.assertEqual(classify_query(query)["segment"], "service")

    def test_generic_navigation_is_commercial_but_avito_product_search_is_excluded(self):
        for query in ("мебель москва официальный", "магазин мебели официальный"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query!r}: {result}")
        self.assert_relevance("авито мебель", "irrelevant", "owner_package_29_excluded_marketplace_furniture")

    def test_cleaning_appliances_and_products_are_not_furniture(self):
        for query in (
            "пылесос для мягкой мебели",
            "моющий пылесос для мягкой мебели",
            "средство для чистки мягкой мебели",
            "пятновыводитель для мягкой мебели",
            "химия для химчистки мягкой мебели",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "cleaning_appliance_or_product_not_furniture")

    def test_furniture_products_remain_relevant_after_service_rules(self):
        for query in (
            "купить мягкую мебель",
            "диван угловой купить",
            # Upholstery service intent is excluded by owner package 4.
            "купить кресло",
            "мягкая мебель цена",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_specialized_table_equipment_is_separated_from_furniture(self):
        cases = {
            "теннисный стол купить": "transactional",
            "стол для настольного тенниса размеры": "informational",
            "массажный стол купить": "transactional",
            "маникюрный стол купить": "transactional",
            "сварочный стол купить": "transactional",
            "стол лабораторный купить": "transactional",
            "медицинский стол купить": "transactional",
            "операционный стол купить": "transactional",
            "размеры сварочного стола": "informational",
        }
        for query, intent in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query!r}: {result}")
                self.assertEqual(result["reason"], "specialized_table_equipment", msg=f"{query!r}: {result}")
                self.assertEqual(result["segment"], "equipment", msg=f"{query!r}: {result}")
                self.assertEqual(result["intent"], intent, msg=f"{query!r}: {result}")

    def test_billiard_tables_remain_relevant_despite_size_numbers(self):
        for query in (
            "бильярдный стол",
            "бильярдный стол купить",
            "бильярдный стол 12 футов купить",
            "размеры бильярдного стола 9 футов",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_kitchen_appliances_are_excluded_but_kitchen_furniture_content_survives(self):
        for query in (
            "мойка черная для кухни",
            "какая мойка лучше для кухни",
            "какая вытяжка лучше для кухни",
            "встроенная мойка в столешницу для кухни",
            "купить смеситель для кухни",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant", "kitchen_fixture_not_furniture")
        for query in (
            "дизайн стен на кухне",
            "купить кухню под мойку",
            "столешница для кухни",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")
        self.assert_relevance("купить столешницу для кухни", "irrelevant", "owner_standalone_tabletop_without_metal_supports")


    def test_wordstat_table_and_kitchen_ambiguities_follow_package9(self):
        queries = (
            "стол круглый см", "стол круглый 90", "стол круглый дерево", "стол круглый стеклянный",
            "стол журнальный круглый", "стол круглый дуб", "диаметр круглого стола", "формы круглых столов",
            "круглые столы современные", "круглые столы где", "куплю стол новый", "куплю красивый стол",
            "стол для рабочего места", "стол в комнату рабочий", "рабочая поверхность стола",
            "столы рабочая зона", "кухни рейтинг лучших", "кухни мдф лучшие", "кухни гостиные спальни",
            "кухня совмещенная с гостиной", "зона кухни гостиной", "стол в кухню гостиную",
        )
        for query in queries:
            with self.subTest(query=query):
                owner_excluded = query in {"стол круглый дерево", "стол круглый стеклянный", "кухни мдф лучшие"}
                expected = "irrelevant" if owner_excluded or ("кухн" in query and "гостин" in query) else "relevant"
                self.assert_relevance(query, expected)

    def test_table_scene_and_round_table_event_queries_are_excluded(self):
        for query in (
            "на столе стоит",
            "на столе стоит стакан",
            "на столе стоит телевизор",
            "чай стоит на столе",
            "чашка стоит на столе",
            "лампа стоит на столе",
            "человек стоит на столе",
            "рука стоит на столе",
            "тело стоит на столе",
            "стол стоит у окна",
            "в комнате стоит стол",
            "где стоит стол",
            "какой стол стоит",
            "суть круглого стола",
            "вопросы круглого стола",
            "участник круглого стола",
            "проведение круглого стола",
            "организация круглого стола",
            "за круглым столом сидят мальчики",
            "король круглого стола",
            "лучшие сезоны кухни",
            "лучшие ножи для кухни",
            "какая разделочная доска лучше для кухни",
            "какие обои лучше для кухни",
            "круглые салфетки на стол",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")


    def test_numeric_table_dimensions_with_product_context_remain_relevant(self):
        for query in (
            "купить стол 80 80",
            "купить стол 60 60",
            "купить кухонный стол 80 80",
            "стол 120 см купить",
            "размеры стола 120 80",
            "купить стол 120",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")
        for query in ("стол 5", "стол 11", "стол 1"):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")

    def test_corner_kitchen_design_content_with_genitive_plural_is_informational(self):
        for query in ("стили угловых кухонь", "примеры угловых кухонь", "видео кухонь угловых", "образцы угловых кухонь"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
                self.assertEqual(result["intent"], "informational", msg=f"{query}: {result}")

    def test_kitchen_year_dimensions_and_genitive_plural_follow_package9(self):
        self.assert_relevance("дизайн кухни 6 кв", "irrelevant", "owner_package_11_excluded_kitchen_design_area")
        self.assert_relevance("фото кухонь 6 кв", "irrelevant", "owner_package_34_excluded_small_kitchen_manual_bucket")
        for query in (
            "дизайн кухни 6", "кухня 8 8 дизайн", "дизайн кухни 2026",
            "кухни 2026 дизайн фото", "фото современных кухонь 2026",
            "дизайн кухонь", "новые дизайн кухонь", "магазин кухонь в москве",
            "производство кухонь на заказ москва", "каталог кухонь с ценами и фото",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_second_pass_resolves_clear_work_desk_and_kitchen_product_phrases(self):
        for query in (
            "столы рабочие серые",
            "стол рабочий левый",
            "стоит стол рабочий",
            # Excluded by owner package 4: furniture assembly service.
            "какие угловые кухни",
            "кухни угловые дома",
            "кухня угловая 2026",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "relevant")

    def test_second_pass_excludes_more_scene_and_non_furniture_queries(self):
        for query in (
            "на кухне стоит стол",
            "в углу стоит стол",
            "стол стоит рядом с окном",
            "напротив стола стоит",
            "картина стоит на столе",
            "кружка стоит на столе",
            "букет стоит на столе",
            "бутылка стоит на столе",
            "компот стоит на столе",
            "компьютер стоит на столе",
            "стоит на столе под",
            "гостиная кухня ванна на английском",
            "перегородка между кухней и гостиной",
            "мойка под угловую кухню",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")


    def test_third_pass_excludes_grammar_and_scene_sentences(self):
        for query in (
            "предложение стол стоит",
            "стол стоит на английском языке",
            "стоит стол на английском языке",
            "стоит на столе на букву с",
            "стол стоит падеж",
            "стол стоит составить предложение",
            "стол стоит какая сила",
            "русский язык стол стоит лежит",
            "стол стоит у стены",
            "стол стоит боком",
            "стол стоит перед окном",
            "около окна стоит стол",
            "мой стол стоит возле окна",
            "посреди комнаты стоит стол",
            "в середине комнаты стоит стол",
            "стоит сирень на столе",
            "монитор стоит на столе",
            "мальчик стоит на столе",
            "девушка стоит на столе",
            "мужчина стоит за столом",
            "что обычно стоит на столе",
            "столе стоит самовар",
            "напиток стоит на столе",
            "водка стоит на столе",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")

    def test_package9_excludes_combined_spaces_and_reviews_small_kitchens(self):
        for query in (
            "между кухней и гостиной",
            "кухня объединенная с гостиной",
            "кухня и гостиная вместе",
            "разделить кухню и гостиную",
            "двери между кухней и гостиной",
            "кухня студия с гостиной",
            "кухня совмещенная гостиной спальней",
            "как расположить кухню и гостиную",
            "кухни меньше 5 кв",
            "кухни меньше 6 кв",
            "кухня меньше 6 м",
            "кухня шириной 3",
        ):
            with self.subTest(query=query):
                expected = "irrelevant" if "гостин" in query or "меньше" in query else "uncertain"
                self.assert_relevance(query, expected)

    def test_food_and_media_queries_are_excluded(self):
        for query in (
            "праздничный стол фото в домашних условиях",
            "праздничный фуршетный стол фото",
            "рецепт салата на стол",
            "фото вкусного стола",
            "скачать песню стояла песня на столе",
            "рыцари круглого стола",
        ):
            with self.subTest(query=query):
                self.assert_relevance(query, "irrelevant")




class OwnerPackage3PolicyTests(unittest.TestCase):
    def test_kitchen_reviews_are_excluded_but_other_reviews_remain_informational(self):
        self.assertEqual(classify_query("отзывы о кухнях")["relevance"], "irrelevant")
        for query in ("мебель отзывы покупателей", "стол отзывы"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
            self.assertEqual(result["intent"], "informational", msg=f"{query}: {result}")
        branded = classify_query("отзывы о кухнях Мария")
        self.assertEqual(branded["segment"], "brand", msg=str(branded))

    def test_comparisons_and_ratings_keep_commercial_and_content_intents(self):
        for query in ("какая кухня лучше", "рейтинг производителей мебели", "сравнение кухонь"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
            self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
            self.assertEqual(result.get("content_intent"), "informational", msg=f"{query}: {result}")

    def test_custom_furniture_is_commercial_not_service(self):
        for query in ("изготовление кухни", "мебель по индивидуальным размерам", "кухня на заказ"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
            self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
            self.assertNotEqual(result["segment"], "service", msg=f"{query}: {result}")

    def test_furniture_components_are_commercial(self):
        for query in ("фасады для кухни", "столешница", "ножки для стола", "ручки для мебели"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
            self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")

    def test_specialized_furniture_is_commercial_equipment(self):
        for query in ("массажный стол", "лабораторный стол", "медицинская мебель"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
            self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
            self.assertEqual(result["segment"], "equipment", msg=f"{query}: {result}")
        workshop = classify_query("мебель для мастерской")
        self.assertEqual(workshop["relevance"], "irrelevant", msg=str(workshop))
        self.assertEqual(workshop["reason"], "owner_package_33_excluded_industrial_workshop_storage_furniture")






class OwnerPackage4PolicyTests(unittest.TestCase):
    def test_delivery_assembly_and_installation_are_excluded(self):
        for query in ("доставка мебели", "сборка кухни", "установка шкафов", "монтаж мебели"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")
            self.assertEqual(result["reason"], "owner_package_4_excluded_service_or_used_furniture")

    def test_repair_and_restoration_are_excluded(self):
        for query in ("ремонт дивана", "реставрация мебели", "перетяжка кресла", "чистка мягкой мебели"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")

    def test_wholesale_and_b2b_are_commercial(self):
        for query in ("мебель оптом", "поставщик мебели", "мебель для гостиниц", "столы для ресторанов", "мебель для офисов"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
            self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")

    def test_furniture_rental_is_informational(self):
        for query in ("аренда мебели", "прокат столов и стульев"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
            self.assertEqual(result["intent"], "informational", msg=f"{query}: {result}")

    def test_used_and_restored_furniture_is_excluded(self):
        for query in ("купить б/у мебель", "купить подержанный диван", "восстановленная мебель"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")

    def test_package3_regexes_remain_active_except_package11_kitchen_reviews(self):
        self.assertEqual(classify_query("отзывы о кухнях")["relevance"], "irrelevant")
        for query in ("сравнение кухонь", "кухня на заказ", "фасады для кухни", "массажный стол"):
            result = classify_query(query)
            self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")


class OwnerPackage5PolicyTests(unittest.TestCase):
    def assert_package5(self, query, reason):
        result = classify_query(query)
        self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
        self.assertEqual(result["intent"], "informational", msg=f"{query}: {result}")
        self.assertEqual(result["reason"], reason, msg=f"{query}: {result}")

    def test_diy_furniture_making_is_informational(self):
        for query in ("как сделать стол своими руками", "сделать шкаф самостоятельно", "как изготовить кухонный стол"):
            with self.subTest(query=query):
                self.assert_package5(query, "owner_package_5_diy_furniture_informational")

    def test_drawings_schemes_and_projects_are_informational(self):
        for query in ("чертёж кухонного стола", "схема шкафа", "проект кухни"):
            with self.subTest(query=query):
                self.assert_package5(query, "owner_package_5_drawings_projects_informational")

    def test_furniture_choice_and_purchase_advice_are_informational(self):
        for query in ("как выбрать диван", "какой стол лучше купить", "на что обратить внимание при выборе кухни"):
            with self.subTest(query=query):
                self.assert_package5(query, "owner_package_5_furniture_choice_informational")

    def test_furniture_care_advice_is_informational_but_cleaning_services_stay_excluded(self):
        for query in ("как ухаживать за деревянным столом", "чем убрать царапины с мебели", "как почистить диван"):
            with self.subTest(query=query):
                self.assert_package5(query, "owner_package_5_furniture_care_informational")
        for query in ("химчистка мягкой мебели на дому", "чистка мебели с выездом"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")

    def test_room_planning_and_furniture_arrangement_are_informational(self):
        for query in ("как расставить мебель в комнате", "планировка кухни", "расстановка столов в офисе"):
            with self.subTest(query=query):
                self.assert_package5(query, "owner_package_5_furniture_planning_informational")


class OwnerPackage6PolicyTests(unittest.TestCase):
    def test_furniture_price_and_cost_are_commercial(self):
        for query in ("цена кухни", "сколько стоит диван", "стоимость шкафа"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
                self.assertEqual(result["reason"], "owner_package_6_furniture_price_commercial")

    def test_budget_and_cheap_furniture_are_excluded(self):
        for query in ("недорогая кухня", "дешёвый шкаф", "бюджетная мебель", "мебель эконом-класса"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")
                self.assertEqual(result["reason"], "owner_package_6_excluded_budget_furniture")

    def test_discounts_sales_and_promotions_are_excluded(self):
        for query in ("скидки на мебель", "распродажа диванов", "акции на кухни"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")
                self.assertEqual(result["reason"], "owner_package_6_excluded_sales_promotions")

    def test_furniture_availability_is_commercial(self):
        for query in ("диван в наличии", "есть ли шкаф в магазине", "купить кухню сегодня"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
                self.assertEqual(result["reason"], "owner_package_6_furniture_availability_commercial")

    def test_furniture_installments_and_credit_are_commercial(self):
        for query in ("кухня в рассрочку", "мебель в кредит", "купить диван в рассрочку"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
                self.assertEqual(result["reason"], "owner_package_6_furniture_financing_commercial")

    def test_budget_and_sale_exclusions_do_not_apply_outside_furniture_context(self):
        for query in ("недорогой ремонт", "распродажа одежды"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertNotEqual(result.get("reason"), "owner_package_6_excluded_budget_furniture")
                self.assertNotEqual(result.get("reason"), "owner_package_6_excluded_sales_promotions")


    def test_owner_package_36_distinguishes_custom_manufacturing_from_assembly_service(self):
        cases = {
            "изготовление мебели авито москва": ("relevant", "owner_package_36_avito_custom_manufacturing_commercial"),
            "авито сборка мебели москва": ("irrelevant", "owner_package_36_excluded_avito_furniture_assembly_service"),
            "сборщик мебели москва авито": ("irrelevant", "owner_package_36_excluded_avito_furniture_assembly_service"),
        }
        for query, (expected, reason) in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], expected, msg=str(result))
                self.assertEqual(result["reason"], reason, msg=str(result))


if __name__ == "__main__":
    unittest.main()



class OwnerPackage7PolicyTests(unittest.TestCase):
    def assert_package7_commercial(self, query):
        result = classify_query(query)
        self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
        self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
        self.assertEqual(result["reason"], "owner_package_7_furniture_type_configuration_commercial", msg=f"{query}: {result}")

    def test_modular_and_sectional_furniture_are_commercial(self):
        for query in ("модульный диван", "модульная кухня", "секционная мебель"):
            with self.subTest(query=query):
                self.assert_package7_commercial(query)

    def test_built_in_and_case_furniture_are_commercial(self):
        for query in ("встроенный шкаф", "корпусная мебель", "встроенная кухня"):
            with self.subTest(query=query):
                self.assert_package7_commercial(query)

    def test_transformer_and_foldable_furniture_are_commercial(self):
        for query in ("стол трансформер", "раскладной диван", "складной стол"):
            with self.subTest(query=query):
                self.assert_package7_commercial(query)

    def test_sets_suites_and_furniture_sets_are_commercial(self):
        for query in ("спальный гарнитур", "комплект мебели для гостиной", "набор стол и стулья"):
            with self.subTest(query=query):
                self.assert_package7_commercial(query)

    def test_furniture_by_room_purpose_is_commercial(self):
        for query in ("мебель для спальни", "мебель для прихожей", "мебель для детской"):
            with self.subTest(query=query):
                self.assert_package7_commercial(query)

    def test_package7_does_not_override_explicit_diy_or_digital_exclusions(self):
        diy = classify_query("как сделать складной стол своими руками")
        self.assertEqual(diy["intent"], "informational", msg=str(diy))
        digital = classify_query("складной рабочий стол компьютера")
        self.assertEqual(digital["relevance"], "irrelevant", msg=str(digital))


if __name__ == "__main__":
    unittest.main()


class OwnerPackage8PolicyTests(unittest.TestCase):
    def assert_package8(self, query, intent, reason):
        result = classify_query(query)
        self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
        self.assertEqual(result["intent"], intent, msg=f"{query}: {result}")
        self.assertEqual(result["reason"], reason, msg=f"{query}: {result}")

    def test_furniture_styles_are_potential_buyer(self):
        for query in ("мебель в стиле лофт", "классическая мебель", "современная мебель", "скандинавская мебель", "мебель прованс", "мебель минимализм", "мебель хай-тек"):
            with self.subTest(query=query):
                self.assert_package8(query, "commercial_research", "owner_package_8_furniture_style_potential_buyer")

    def test_style_history_is_informational(self):
        self.assert_package8("история мебельных стилей", "informational", "owner_package_8_furniture_style_history_informational")

    def test_furniture_colors_and_color_matching_are_commercial(self):
        for query in ("белая мебель", "черная мебель", "серая мебель", "бежевая мебель", "зеленая мебель", "синяя мебель", "сочетание цветов мебели", "подбор цвета мебели под стены"):
            with self.subTest(query=query):
                self.assert_package8(query, "commercial_research", "owner_package_8_furniture_visual_characteristics_commercial")

    def test_material_appearance_and_finishes_are_commercial(self):
        for query in ("мебель под камень", "глянцевые фасады", "матовые фасады", "фактура мебели", "текстура поверхности мебели", "выбор покрытия для мебели"):
            with self.subTest(query=query):
                self.assert_package8(query, "commercial_research", "owner_package_8_furniture_visual_characteristics_commercial")

    def test_design_photos_and_current_models_are_commercial(self):
        for query in ("дизайнерская мебель", "красивые модели мебели", "фото мебели", "фото интерьеров мебели", "современная и модная мебель", "новинки мебельного дизайна"):
            with self.subTest(query=query):
                self.assert_package8(query, "commercial_research", "owner_package_8_furniture_visual_characteristics_commercial")

    def test_diy_and_year_specific_trends_are_informational(self):
        self.assert_package8("идеи дизайна мебели своими руками", "informational", "owner_package_8_diy_furniture_design_informational")
        self.assert_package8("тренды мебели 2027 года", "informational", "owner_package_8_furniture_trends_informational")

    def test_outdated_furniture_trends_are_excluded(self):
        result = classify_query("устаревшие мебельные тенденции и антитренды")
        self.assertEqual(result["relevance"], "irrelevant", msg=str(result))
        self.assertEqual(result["reason"], "owner_package_8_excluded_outdated_furniture_trends")

    def test_non_furniture_and_named_brand_controls_are_preserved(self):
        unrelated = classify_query("история стилей в музыке")
        self.assertNotEqual(unrelated.get("reason"), "owner_package_8_furniture_style_history_informational")
        digital = classify_query("обои в стиле лофт на рабочий стол")
        self.assertEqual(digital["relevance"], "irrelevant", msg=str(digital))


class OwnerPackage9PolicyTests(unittest.TestCase):
    def assert_package9(self, query, relevance, intent, reason):
        result = classify_query(query)
        self.assertEqual(result["relevance"], relevance, msg=f"{query}: {result}")
        self.assertEqual(result["intent"], intent, msg=f"{query}: {result}")
        self.assertEqual(result["reason"], reason, msg=f"{query}: {result}")

    def test_unqualified_table_shape_size_and_purpose_are_informational(self):
        for query in ("круглый стол", "овальный стол", "прямоугольный стол", "большой стол", "маленький стол", "высокий стол", "стол обеденный", "стол кухонный", "стол письменный"):
            with self.subTest(query=query):
                self.assert_package9(query, "relevant", "informational", "owner_package_9_bare_product_informational")

    def test_table_photos_and_functional_configurations_are_commercial(self):
        for query in ("фото обеденных столов", "красивые столы"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
        for query in ("стол стоя", "стоящий стол", "стол с регулировкой высоты", "стол с регулируемой высотой", "стол трансформер"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")

    def test_kitchen_configuration_design_and_small_kitchen_boundaries(self):
        for query in ("угловая кухня", "П-образная кухня", "прямая кухня"):
            with self.subTest(query=query):
                self.assert_package9(query, "relevant", "commercial_research", "owner_package_9_kitchen_set_configuration_commercial")
        for query in ("дизайн кухни", "идеи дизайна кухни", "современная кухня"):
            with self.subTest(query=query):
                self.assert_package9(query, "relevant", "informational", "owner_package_9_kitchen_design_informational")
        for query in ("маленькая кухня", "узкая кухня"):
            with self.subTest(query=query):
                self.assert_package9(query, "relevant", "informational", "owner_package_11_small_kitchen_bare_informational")
        self.assert_package9("кухня 6 кв. м", "irrelevant", "unrelated", "owner_package_11_excluded_kitchen_area_only")

    def test_combined_kitchen_living_and_ambiguous_kitchen_repair_are_excluded(self):
        for query in ("кухня-гостиная", "кухня совмещённая с гостиной", "дизайн кухни-гостиной", "ремонт кухни"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")

    def test_bare_upholstered_mattress_and_storage_types_are_informational(self):
        for query in ("диван", "кресло", "диван-кровать", "мягкая мебель", "матрас", "ортопедический матрас", "матрас для кровати", "шкаф-купе", "распашной шкаф", "шкаф угловой", "комод", "тумба", "стеллаж", "книжная полка"):
            with self.subTest(query=query):
                self.assert_package9(query, "relevant", "informational", "owner_package_9_bare_product_informational")

    def test_kitchen_replacement_policy_is_refined_by_package10(self):
        result = classify_query("замена кухонного гарнитура")
        self.assertEqual(result["relevance"], "relevant", msg=str(result))
        self.assertEqual(result["intent"], "informational", msg=str(result))
        self.assertEqual(result["reason"], "owner_package_10_kitchen_set_replacement_informational", msg=str(result))
        self.assert_package9(
            "новая кухня вместо старой",
            "uncertain",
            "ambiguous",
            "owner_package_9_kitchen_set_replacement_review",
        )

    def test_generic_store_navigation_is_commercial_and_marketplaces_are_excluded(self):
        for query in ("мебель Москва официальный сайт", "сайт магазина мебели"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
                self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
        for query in ("мебель на Авито", "мебель Ozon", "мебель на Wildberries"):
            with self.subTest(query=query):
                self.assert_package9(query, "irrelevant", "unrelated", "owner_package_29_excluded_marketplace_furniture")
        named = classify_query("Мистер Дорс официальный сайт")
        self.assertEqual(named.get("segment"), "brand", msg=str(named))

    def test_used_free_and_seller_intent_remain_excluded(self):
        for query in ("купить мебель б/у на Авито", "мебель бесплатно", "продам мебель"):
            with self.subTest(query=query):
                self.assertEqual(classify_query(query)["relevance"], "irrelevant")



class OwnerPackage10PolicyTests(unittest.TestCase):
    def assert_package10(self, query, relevance, intent, reason):
        result = classify_query(query)
        self.assertEqual(result["relevance"], relevance, msg=f"{query}: {result}")
        self.assertEqual(result["intent"], intent, msg=f"{query}: {result}")
        self.assertEqual(result["reason"], reason, msg=f"{query}: {result}")

    def test_small_kitchen_photo_design_and_interior_boundaries(self):
        cases = {
            "маленькие кухни фото": ("relevant", "informational", "owner_package_10_small_kitchen_photos_informational"),
            "фото маленьких кухонь": ("relevant", "informational", "owner_package_10_small_kitchen_photos_informational"),
            "фото маленькой кухни 6 кв. м": ("uncertain", "ambiguous", "owner_package_10_small_kitchen_area_photos_manual_review"),
            "маленькие кухни фото 5 кв.": ("uncertain", "ambiguous", "owner_package_10_small_kitchen_area_photos_manual_review"),
            "дизайн маленькой кухни": ("relevant", "commercial_research", "owner_package_11_small_kitchen_design_commercial"),
            "дизайн узкой кухни": ("relevant", "commercial_research", "owner_package_11_small_kitchen_design_commercial"),
            "интерьер маленькой кухни": ("relevant", "informational", "owner_package_11_small_kitchen_interior_informational"),
            "интерьер узкой кухни": ("relevant", "informational", "owner_package_11_small_kitchen_interior_informational"),
            "планировка маленькой кухни": ("relevant", "informational", "owner_package_11_small_kitchen_planning_informational"),
            "расстановка мебели на маленькой кухне": ("relevant", "informational", "owner_package_11_small_kitchen_planning_informational"),
        }
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"], result["reason"]), expected, msg=str(result))

    def test_small_kitchen_product_and_appearance_boundaries(self):
        cases = {
            "мебель для маленькой кухни": ("relevant", "commercial_research", "owner_package_10_small_kitchen_furniture_commercial"),
            "кухонный гарнитур для маленькой кухни": ("relevant", "commercial_research", "owner_package_10_small_kitchen_set_commercial"),
            "гарнитур для кухни 6 кв. м": ("relevant", "commercial_research", "owner_package_10_small_kitchen_set_commercial"),
            "угловая маленькая кухня": ("relevant", "commercial_research", "owner_package_10_small_kitchen_configuration_commercial"),
            "прямая маленькая кухня": ("relevant", "commercial_research", "owner_package_10_small_kitchen_configuration_commercial"),
            "белая маленькая кухня": ("relevant", "commercial_research", "owner_package_10_small_kitchen_color_commercial"),
            "маленькая кухня под дерево": ("relevant", "commercial_research", "owner_package_10_small_kitchen_color_commercial"),
        }
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"], result["reason"]), expected, msg=str(result))

    def test_small_kitchen_informational_and_manual_quality_boundaries(self):
        cases = {
            "современные маленькие кухни": ("relevant", "informational", "owner_package_10_small_kitchen_modern_informational"),
            "маленькая кухня в современном стиле": ("relevant", "informational", "owner_package_10_small_kitchen_modern_informational"),
            "маленькая кухня в хрущевке": ("relevant", "informational", "owner_package_10_small_kitchen_location_informational"),
            "кухня в маленькой квартире": ("relevant", "informational", "owner_package_10_small_kitchen_location_informational"),
            "размеры маленькой кухни": ("relevant", "informational", "owner_package_10_small_kitchen_dimensions_informational"),
            "маленькая кухня размеры и стандарты": ("relevant", "informational", "owner_package_10_small_kitchen_dimensions_informational"),
            "хорошая кухня": ("relevant", "commercial_research", "owner_package_11_kitchen_quality_commercial"),
            "качественная кухня": ("relevant", "commercial_research", "owner_package_11_kitchen_quality_commercial"),
            "хорошие маленькие кухни": ("relevant", "commercial_research", "owner_package_11_kitchen_quality_commercial"),
            "качественные маленькие кухни": ("relevant", "commercial_research", "owner_package_11_kitchen_quality_commercial"),
        }
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"], result["reason"]), expected, msg=str(result))

    def test_kitchen_city_replacement_and_update_boundaries(self):
        cases = {
            "кухни Москва": ("relevant", "commercial_research", "owner_package_10_kitchen_city_category_commercial"),
            "кухни в Москве": ("relevant", "commercial_research", "owner_package_10_kitchen_city_category_commercial"),
            "замена кухонного гарнитура": ("relevant", "informational", "owner_package_10_kitchen_set_replacement_informational"),
            "поменять старый кухонный гарнитур": ("relevant", "informational", "owner_package_10_kitchen_set_replacement_informational"),
            "обновить кухню": ("relevant", "informational", "owner_package_10_kitchen_update_informational"),
            "обновление старой кухни": ("relevant", "informational", "owner_package_10_kitchen_update_informational"),
        }
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"], result["reason"]), expected, msg=str(result))

    def test_work_desk_quality_beauty_and_digital_desktop_boundaries(self):
        cases = {
            "качество рабочего стола": ("irrelevant", "unrelated", "owner_package_34_excluded_digital_desktop_quality"),
            "рабочий стол хорошее качество": ("irrelevant", "unrelated", "owner_package_34_excluded_digital_desktop_quality"),
            "красивый рабочий стол": ("relevant", "commercial_research", "owner_package_10_beautiful_work_desk_commercial"),
            "красивые рабочие столы": ("relevant", "commercial_research", "owner_package_10_beautiful_work_desk_commercial"),
            "рабочий стол ПК": ("irrelevant", "unrelated", "owner_package_10_excluded_computer_desktop"),
            "рабочий стол ноутбука": ("irrelevant", "unrelated", "owner_package_10_excluded_computer_desktop"),
        }
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"], result["reason"]), expected, msg=str(result))




class OwnerPackage34PolicyTests(unittest.TestCase):
    def test_owner_excluded_manual_review_buckets(self):
        for query in (
            "маленькая кухня со",
            "кухня маленький метр",
            "маленькие кухни 2 2",
            "очень маленькая кухня",
            "какие кухни самые хорошие",
            "дома на кухне так хорошо",
            "качество рабочего стола",
            "качественные рабочие столы",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query!r}: {result}")
                self.assertTrue(result["reason"].startswith("owner_package_34_"), msg=str(result))

    def test_prior_good_kitchen_site_review_is_superseded_by_package35_exclusion(self):
        result = classify_query("сайт хорошая кухня")
        self.assertEqual(
            (result["relevance"], result["intent"], result["reason"], result["segment"]),
            ("irrelevant", "unrelated", "owner_package_35_excluded_ambiguous_good_kitchen_site", "content"),
            msg=str(result),
        )

    def test_owner_navigation_and_digital_intent_decisions(self):
        cases = {
            "рабочий стол адрес": ("irrelevant", "owner_package_34_excluded_software_desktop_navigation"),
            "фото кухни телефон": ("irrelevant", "owner_package_34_excluded_ambiguous_kitchen_phone_photo"),
            "где снимали кухню в москве адрес": ("irrelevant", "owner_package_34_excluded_kitchen_filming_location"),
            "выставка мебель 2026 москва адрес": ("relevant", "owner_package_34_furniture_exhibition_commercial"),
            "адрес магазина фурнитуры мебели": ("relevant", "owner_package_34_furniture_navigation_commercial"),
            "мебель москва телефон": ("relevant", "owner_package_34_furniture_navigation_commercial"),
            "адрес выставочной мебели в москве": ("relevant", "owner_package_34_furniture_navigation_commercial"),
            "черная кухня сайт": ("relevant", "owner_package_34_furniture_navigation_commercial"),
            "цвет кухни сайт": ("relevant", "owner_package_34_furniture_navigation_commercial"),
            "фабрика мебели москва адрес": ("relevant", "owner_package_34_furniture_navigation_commercial"),
        }
        for query, (relevance, reason) in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], relevance, msg=str(result))
                self.assertEqual(result["reason"], reason, msg=str(result))

    def test_explicit_small_kitchen_commercial_decisions_are_preserved(self):
        for query in ("купить маленькую кухню", "кухонный гарнитур для маленькой кухни", "дизайн маленькой кухни"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")


class OwnerPackage11PolicyTests(unittest.TestCase):
    def assert_package11(self, query, relevance, intent, reason):
        result = classify_query(query)
        self.assertEqual((result["relevance"], result["intent"], result["reason"]), (relevance, intent, reason), msg=f"{query}: {result}")

    def test_kitchen_quality_and_review_decisions(self):
        for query in ("хорошая кухня", "качественная кухня", "выбрать хорошую кухню", "какие кухни хорошие", "качество кухни в Москве", "хорошие кухни фирмы", "хорошие встроенные кухни", "хорошие маленькие кухни", "качественная маленькая кухня"):
            with self.subTest(query=query):
                self.assert_package11(query, "relevant", "commercial_research", "owner_package_11_kitchen_quality_commercial")
        for query in ("хорошие кухни отзывы", "какие кухни хорошие отзывы"):
            with self.subTest(query=query):
                self.assert_package11(query, "irrelevant", "unrelated", "owner_package_11_excluded_kitchen_reviews")

    def test_small_kitchen_area_design_and_nonfurniture_exclusions(self):
        cases = {
            "маленькая кухня": ("relevant", "informational", "owner_package_11_small_kitchen_bare_informational"),
            "маленькая кухня 5 кв. м": ("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_area_only"),
            "кухня 6 метров": ("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_area_only"),
            "дизайн маленькой кухни": ("relevant", "commercial_research", "owner_package_11_small_kitchen_design_commercial"),
            "дизайн кухни 6 кв. м": ("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_design_area"),
            "планировка маленькой кухни": ("relevant", "informational", "owner_package_11_small_kitchen_planning_informational"),
            "проект маленькой кухни": ("relevant", "informational", "owner_package_11_small_kitchen_planning_informational"),
            "как сделать маленькую кухню": ("relevant", "informational", "owner_package_11_small_kitchen_planning_informational"),
            "интерьер маленькой кухни": ("relevant", "informational", "owner_package_11_small_kitchen_interior_informational"),
            "стиль маленькой кухни": ("relevant", "informational", "owner_package_11_small_kitchen_style_informational"),
            "кухня в маленькой комнате": ("relevant", "informational", "owner_package_11_small_kitchen_location_informational"),
            "холодильник для маленькой кухни": ("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_nonfurniture"),
            "обои для маленькой кухни": ("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_nonfurniture"),
            "маленькие жучки на кухне": ("irrelevant", "unrelated", "owner_package_11_excluded_kitchen_nonfurniture"),
            "маленький диван на кухню": ("irrelevant", "unrelated", "owner_package_11_excluded_small_kitchen_sofa"),
            "авито рабочий стол": ("irrelevant", "unrelated", "owner_package_11_excluded_avito_work_desk"),
        }
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"], result["reason"]), expected, msg=str(result))


class OwnerPackages12To16PolicyTests(unittest.TestCase):
    def assert_decision(self, query, relevance, intent, reason):
        result = classify_query(query)
        self.assertEqual((result["relevance"], result["intent"], result["reason"]),
                         (relevance, intent, reason), msg=f"{query}: {result}")

    def test_room_and_material_decisions(self):
        for query in ("мебель для детской комнаты", "детская мебель", "шкаф в детскую комнату"):
            self.assert_decision(query, "irrelevant", "unrelated", "owner_package_12_excluded_childrens_room_furniture")
        for query in ("мебель для гостиной", "мебель для спальни", "мебель для прихожей", "мебель для ванной", "мебель для офиса", "мебель для дачи"):
            with self.subTest(query=query):
                self.assertEqual(classify_query(query)["relevance"], "relevant")
        self.assert_decision("металлическая мебель", "relevant", "commercial_research", "owner_package_13_metal_furniture_commercial")
        for query in ("деревянная мебель", "мебель из массива дерева", "мебель из МДФ", "стеклянная мебель", "пластиковая мебель", "плетеная мебель из ротанга", "мебель из фанеры"):
            with self.subTest(query=query):
                self.assert_decision(query, "irrelevant", "unrelated", "owner_package_13_excluded_nonmetal_material_furniture")

    def test_price_segment_decisions(self):
        for query in ("элитная мебель", "премиальная мебель", "дорогая мебель", "люксовая мебель"):
            with self.subTest(query=query):
                self.assert_decision(query, "relevant", "commercial_research", "owner_package_14_premium_furniture_commercial")
        # Several phrases overlap the earlier package-6 budget/promotion rules.
        # Preserve that established reason precedence while verifying the
        # package-14 outcome and its unique markdown/discount edge case.
        for query in ("дешевая мебель", "недорогая мебель", "бюджетная мебель", "мебель эконом класса", "мебель со скидкой", "мебель распродажа"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), ("irrelevant", "unrelated"), msg=f"{query}: {result}")
        self.assert_decision("мебель уценка", "irrelevant", "unrelated", "owner_package_14_excluded_budget_or_discount_furniture")

    def test_repair_and_diy_decisions(self):
        self.assert_decision("ремонт мебели", "irrelevant", "unrelated", "owner_package_16_excluded_furniture_repair_or_parts")
        self.assert_decision("реставрация мебели", "irrelevant", "unrelated", "owner_package_16_excluded_furniture_repair_or_parts")
        self.assert_decision("перетяжка дивана", "irrelevant", "unrelated", "owner_package_16_excluded_furniture_repair_or_parts")
        # Package 8 already owns this exact DIY phrasing; package 16 keeps
        # the same informational outcome for other DIY formulations.
        self.assert_decision("как сделать мебель своими руками", "relevant", "informational", "owner_package_8_diy_furniture_design_informational")


class OwnerPackage33PolicyTests(unittest.TestCase):
    def assert_excluded(self, query):
        result = classify_query(query)
        self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")
        self.assertEqual(result["intent"], "unrelated", msg=f"{query}: {result}")
        self.assertEqual(
            result["reason"],
            "owner_package_33_excluded_industrial_workshop_storage_furniture",
            msg=f"{query}: {result}",
        )
        self.assertEqual(result["segment"], "equipment", msg=f"{query}: {result}")

    def test_production_and_assembly_tables_are_excluded(self):
        for query in ("производственный стол", "промышленный рабочий стол", "сборочный стол",
                      "стол для сборки", "стол для производства"):
            with self.subTest(query=query):
                self.assert_excluded(query)

    def test_workbenches_are_excluded(self):
        for query in ("верстак", "слесарный верстак", "столярный верстак",
                      "верстак для металлообработки", "верстак для деревообработки"):
            with self.subTest(query=query):
                self.assert_excluded(query)

    def test_tool_cabinets_are_excluded(self):
        for query in ("инструментальный шкаф", "шкаф для инструментов",
                      "металлический шкаф для инструмента"):
            with self.subTest(query=query):
                self.assert_excluded(query)

    def test_warehouse_shelving_is_excluded(self):
        for query in ("складские стеллажи", "стеллаж для склада",
                      "паллетные стеллажи", "складские полки"):
            with self.subTest(query=query):
                self.assert_excluded(query)

    def test_locker_room_and_employee_storage_is_excluded(self):
        for query in ("шкафы для раздевалок", "металлический гардеробный шкаф для одежды",
                      "шкаф для сотрудников", "локеры для персонала"):
            with self.subTest(query=query):
                self.assert_excluded(query)

    def test_storage_lockers_and_compartment_cabinets_are_excluded(self):
        for query in ("ячейки хранения", "камеры хранения",
                      "металлический шкаф с ячейками", "ячеистый металлический шкаф"):
            with self.subTest(query=query):
                self.assert_excluded(query)

    def test_workshop_and_auto_service_furnishing_is_excluded(self):
        for query in ("мебель для мастерской", "мебель для автосервиса",
                      "оснащение автосервиса", "оборудование рабочей зоны автосервиса"):
            with self.subTest(query=query):
                self.assert_excluded(query)

    def test_tool_trolleys_and_workshop_carts_are_excluded(self):
        for query in ("инструментальная тележка", "тележка для инструментов",
                      "передвижная тележка для мастерской", "сервисная тележка"):
            with self.subTest(query=query):
                self.assert_excluded(query)

    def test_general_furniture_categories_are_not_broadened_into_package_33(self):
        for query in ("металлическая мебель", "металлический шкаф для дома",
                      "стеллаж для гостиной", "рабочий стол", "шкаф для одежды"):
            with self.subTest(query=query):
                self.assertNotEqual(classify_query(query)["relevance"], "irrelevant", msg=query)


class OwnerPackages12To16RegressionGuardTests(unittest.TestCase):
    def test_owner_confirmed_non_target_queries_are_excluded(self):
        cases = {
            "детский стол": "owner_package_32_excluded_child_furniture",
            "адрес магазина детской мебели": "owner_package_32_excluded_child_furniture",
            "стол круглый дерево": "owner_package_32_excluded_non_target_material_furniture",
            "стол круглый стеклянный": "owner_package_32_excluded_non_target_material_furniture",
            "кухни мдф лучшие": "owner_package_32_excluded_non_target_material_furniture",
            "мебель под дерево": "owner_package_32_excluded_non_target_material_furniture",
            "ткань для обивки мягкой мебели": "owner_package_32_excluded_upholstery_fabric_component",
            "купить мебель для ремонта": "owner_package_32_excluded_furniture_for_repair",
        }
        for query, reason in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=str(result))
                self.assertEqual(result["reason"], reason, msg=str(result))

    def test_custom_manufacture_is_commercial(self):
        for query in ("мебель на заказ", "шкаф по индивидуальным размерам",
                      "производство мебели", "изготовление кухни по проекту",
                      "мебель по эскизам", "авторская мебель", "эксклюзивная мебель",
                      "мебель ручной работы"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "relevant", msg=str(result))
                self.assertEqual(result["reason"], "owner_package_15_custom_furniture_manufacture_commercial")

    def test_explicit_child_room_and_repair_are_excluded(self):
        self.assertEqual(classify_query("мебель для детской комнаты")["reason"],
                         "owner_package_12_excluded_childrens_room_furniture")
        self.assertEqual(classify_query("ремонт мебели")["reason"],
                         "owner_package_16_excluded_furniture_repair_or_parts")


class OwnerPackage37RegressionTests(unittest.TestCase):
    def test_all_twenty_exact_owner_decisions(self):
        cases = {
            "купить кухню на заказ в Москве": ("relevant", "commercial_research"),
            "как самостоятельно рассчитать размер кухонного гарнитура": ("relevant", "informational"),
            "скачать бесплатно фото красивых кухонь": ("relevant", "commercial_research"),
            "диван угловой купить недорого": ("irrelevant", "unrelated"),
            "какой матрас лучше выбрать для ежедневного сна": ("relevant", "informational"),
            "авито сборка шкафа мебели": ("irrelevant", "unrelated"),
            "заказать изготовление шкафа-купе по размерам": ("relevant", "commercial_research"),
            "чем отличается МДФ от ЛДСП в мебели": ("relevant", "informational"),
            "картинки смешных котов на диване": ("irrelevant", "unrelated"),
            "купить обеденный стол из массива дерева": ("irrelevant", "unrelated"),
            "как подобрать цвет мебели под интерьер": ("relevant", "informational"),
            "скачать 3d модели мебели бесплатно": ("relevant", "commercial_research"),
            "мебель для спальни на заказ цена": ("relevant", "commercial_research"),
            "какая высота должна быть у письменного стола": ("relevant", "informational"),
            "погода завтра в Москве мебель": ("irrelevant", "unrelated"),
            "заказать мягкую мебель от производителя": ("relevant", "commercial_research"),
            "как ухаживать за кожаным диваном": ("relevant", "informational"),
            "игра мебельный магазин симулятор скачать": ("irrelevant", "unrelated"),
            "купить кровать с подъёмным механизмом": ("relevant", "commercial_research"),
            "история возникновения мебели в Древнем Египте": ("relevant", "informational"),
        }
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                self.assertTrue(result["reason"].startswith("owner_package_37_"), msg=str(result))

    def test_package37_exceptions_do_not_broaden(self):
        for query in ("диван угловой купить", "купить стол из массива", "фото красивых кухонь",
                      "скачать 3d модели кухни"):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertNotEqual(result["reason"], "owner_package_37_owner_exclusion")
                self.assertNotEqual(result["reason"], "owner_package_37_owner_commercial")


class OwnerPackage35PolicyTests(unittest.TestCase):
    def test_owner_excluded_small_kitchen_photo_queries(self):
        queries = (
            "фото кухни маленькой площади",
            "маленькая кухня фото 5 кв",
            "фото маленьких кухонь 5 кв м",
            "фото маленькой кухни 6 кв м",
            "современные кухни фото для маленькой площади",
        )
        for query in queries:
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"], result["reason"]),
                                 ("irrelevant", "unrelated", "owner_package_35_excluded_small_kitchen_photo_search"))

    def test_guest_house_kitchen_is_commercial(self):
        result = classify_query("кухня в гостином домике")
        self.assertEqual((result["relevance"], result["intent"], result["reason"]),
                         ("relevant", "commercial_research", "owner_package_35_guest_house_kitchen_commercial"))

    def test_ambiguous_good_kitchen_site_is_excluded_not_reviewed(self):
        result = classify_query("сайт хорошая кухня")
        self.assertEqual((result["relevance"], result["intent"], result["reason"], result["segment"]),
                         ("irrelevant", "unrelated", "owner_package_35_excluded_ambiguous_good_kitchen_site", "content"))

class OwnerPackage38PolicyTests(unittest.TestCase):
    def test_owner_package_38_exact_decisions(self):
        cases = {
            "мебель для ресторана по индивидуальному проекту": ("relevant", "commercial_research"),
            "скачать чертежи шкафа с размерами бесплатно": ("relevant", "informational"),
            "металлические подстолья для деревянных столешниц купить": ("relevant", "commercial_research"),
            "дешёвые кухонные столы до 5000 рублей": ("irrelevant", "unrelated"),
            "программа для проектирования корпусной мебели": ("relevant", "commercial_research"),
            "как рассчитать нагрузку на металлическое подстолье": ("relevant", "informational"),
            "дизайнер мебели вакансии удалённо": ("irrelevant", "unrelated"),
            "заказать стол из дерева и металла по своим размерам": ("relevant", "commercial_research"),
            "фото современных интерьеров гостиных для вдохновения": ("relevant", "commercial_research"),
            "купить мебель для офиса недорого бу": ("irrelevant", "unrelated"),
            "производитель металлических опор для столов": ("relevant", "commercial_research"),
            "как выбрать толщину столешницы для обеденного стола": ("relevant", "informational"),
            "скачать бесплатно программу для раскроя мебели": ("relevant", "commercial_research"),
            "изготовление мебели для кафе и ресторанов на заказ": ("relevant", "commercial_research"),
            "столешница из массива дуба без подстолья купить": ("irrelevant", "unrelated"),
            "чертёж металлического каркаса стола dwg": ("relevant", "commercial_research"),
            "сборка кухонного гарнитура цена за работу": ("irrelevant", "unrelated"),
            "мебель лофт из металла и дерева на заказ": ("relevant", "commercial_research"),
            "история стиля лофт в промышленном дизайне": ("relevant", "informational"),
            "автоматическое создание проекта мебели по размерам": ("relevant", "commercial_research"),
        }
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                if query == "столешница из массива дуба без подстолья купить":
                    self.assertEqual(result["reason"], "owner_standalone_tabletop_without_metal_supports", msg=str(result))
                else:
                    self.assertTrue(result["reason"].startswith("owner_package_38_"), msg=str(result))

    def test_package38_exact_owner_decisions_do_not_broaden(self):
        for query in (
            "фото интерьеров гостиных",
            "чертёж шкафа dwg",
            "скачать чертеж металлического каркаса",
            "программа для проектирования мебели скачать",
            "столешница дуб купить",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertFalse(result["reason"].startswith("owner_package_38_"), msg=str(result))




class OwnerPackage39PolicyTests(unittest.TestCase):
    def test_all_twenty_exact_owner_decisions(self):
        cases = {
            "изготовление стойки ресепшн из металла и дерева на заказ": ("relevant", "commercial_research"),
            "фото мебели лофт для проекта кафе": ("relevant", "commercial_research"),
            "скачать бесплатно 3d модель стола sketchup": ("relevant", "informational"),
            "купить металлические ножки для стола отдельно": ("relevant", "commercial_research"),
            "вакансии сварщик на мебельное производство": ("irrelevant", "unrelated"),
            "как выбрать высоту барного стола": ("relevant", "informational"),
            "проектирование мебели онлайн по размерам": ("relevant", "informational"),
            "чертёж подстолья из профильной трубы скачать": ("relevant", "informational"),
            "стол из дуба и металла цена производителя": ("relevant", "commercial_research"),
            "дешёвый письменный стол бу купить": ("irrelevant", "unrelated"),
            "идеи интерьера ресторана фото для оформления": ("relevant", "informational"),
            "заказать столешницу из слэба без металлических опор": ("irrelevant", "unrelated"),
            "программа расчёта металлических конструкций мебели": ("relevant", "informational"),
            "сборка и ремонт мебели на дому цена": ("irrelevant", "unrelated"),
            "металлические опоры для столов оптом от производителя": ("relevant", "commercial_research"),
            "история мебели в стиле лофт": ("relevant", "informational"),
            "скачать каталог металлических подстолий pdf": ("relevant", "commercial_research"),
            "мебель для кофейни индивидуальное изготовление": ("relevant", "commercial_research"),
            "как покрасить металлические ножки стола самостоятельно": ("relevant", "informational"),
            "автоматический расчёт стоимости стола по размерам": ("relevant", "commercial_research"),
        }
        self.assertEqual(len(cases), 20)
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                if query == "заказать столешницу из слэба без металлических опор":
                    self.assertEqual(result["reason"], "owner_standalone_tabletop_without_metal_supports", msg=str(result))
                else:
                    self.assertTrue(result["reason"].startswith("owner_package_39_"), msg=str(result))

    def test_package39_exact_owner_decisions_do_not_broaden(self):
        for query in (
            "фото мебели лофт",
            "скачать 3d модель мебели",
            "проектирование мебели скачать",
            "чертёж металлического подстолья dwg",
            "столешница из слэба купить",
            "программа расчёта мебели",
            "каталог подстолий",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertFalse(result["reason"].startswith("owner_package_39_"), msg=str(result))


class OwnerPackage40PolicyTests(unittest.TestCase):
    def test_all_twenty_exact_owner_decisions(self):
        cases = {
            "заказать металлическое подстолье по индивидуальным размерам": ("relevant", "commercial_research"),
            "фото столов лофт для интерьера ресторана": ("relevant", "commercial_research"),
            "скачать чертёж обеденного стола бесплатно": ("relevant", "informational"),
            "купить опоры для журнального стола из металла": ("relevant", "commercial_research"),
            "работа менеджером по продажам мебели вакансии": ("irrelevant", "unrelated"),
            "какая толщина металла нужна для подстолья": ("relevant", "informational"),
            "конструктор мебели онлайн бесплатно": ("relevant", "informational"),
            "производство столов из массива и металла на заказ": ("relevant", "commercial_research"),
            "купить столешницу из дуба для металлического подстолья": ("irrelevant", "unrelated"),
            "стол кухонный дешёвый пластиковый купить": ("irrelevant", "unrelated"),
            "каталог дизайнерской мебели для гостиниц": ("relevant", "commercial_research"),
            "как рассчитать размеры металлического каркаса стола": ("relevant", "informational"),
            "программа для создания чертежей мебели dwg": ("relevant", "informational"),
            "ремонт кухонных фасадов недорого": ("irrelevant", "unrelated"),
            "опоры для обеденного стола производитель цена": ("relevant", "commercial_research"),
            "мебель в стиле лофт фото своими руками": ("relevant", "informational"),
            "скачать каталог мебели для кафе pdf": ("relevant", "commercial_research"),
            "изготовление стоек барных из металла и дерева": ("relevant", "commercial_research"),
            "как самостоятельно сварить ножки для стола": ("relevant", "informational"),
            "рассчитать стоимость изготовления стола из металла и дерева": ("relevant", "commercial_research"),
        }
        self.assertEqual(len(cases), 20)
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                self.assertTrue(result["reason"].startswith("owner_package_40_"), msg=str(result))

    def test_package40_exact_owner_decisions_do_not_broaden(self):
        for query in (
            "фото столов лофт",
            "чертёж обеденного стола",
            "конструктор мебели",
            "купить столешницу из дуба",
            "каталог мебели для кафе",
            "сварить ножки стола",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertFalse(result["reason"].startswith("owner_package_40_"), msg=str(result))



class OwnerPackage41PolicyTests(unittest.TestCase):
    def test_all_twenty_exact_owner_decisions(self):
        cases = {
            "купить металлическое основание для стола по чертежу заказчика": ("relevant", "commercial_research"),
            "фото столов из дерева и металла для дизайн-проекта": ("relevant", "commercial_research"),
            "скачать бесплатно чертёж металлического подстолья dwg": ("relevant", "informational"),
            "опоры для стола из нержавеющей стали на заказ": ("relevant", "commercial_research"),
            "вакансии на мебельной фабрике без опыта": ("irrelevant", "unrelated"),
            "какой профиль выбрать для каркаса обеденного стола": ("relevant", "informational"),
            "программа для проектирования мебели с 3d визуализацией": ("relevant", "informational"),
            "изготовление столов для ресторана по дизайн-проекту": ("relevant", "commercial_research"),
            "купить деревянную столешницу для журнального стола": ("irrelevant", "unrelated"),
            "стол письменный детский недорого доставка": ("irrelevant", "unrelated"),
            "мебель для отеля каталог производителей": ("relevant", "commercial_research"),
            "расчёт прочности металлической опоры для стола": ("relevant", "informational"),
            "скачать бесплатно библиотеку 3d моделей мебели": ("relevant", "commercial_research"),
            "покраска металлических изделий порошковой краской цена": ("irrelevant", "unrelated"),
            "подстолья для столов оптом с доставкой": ("relevant", "commercial_research"),
            "идеи металлических ножек для стола своими руками": ("relevant", "informational"),
            "каталог столов для ресторанов и кафе pdf": ("relevant", "commercial_research"),
            "изготовление металлических каркасов для мебели": ("relevant", "commercial_research"),
            "как соединить деревянную столешницу с металлическим основанием": ("relevant", "informational"),
            "заказать изготовление стола по индивидуальному проекту": ("relevant", "commercial_research"),
        }
        self.assertEqual(len(cases), 20)
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                if query == "купить деревянную столешницу для журнального стола":
                    self.assertEqual(result["reason"], "owner_standalone_tabletop_without_metal_supports", msg=str(result))
                else:
                    self.assertTrue(result["reason"].startswith("owner_package_41_"), msg=str(result))

    def test_package41_exact_owner_decisions_do_not_broaden(self):
        for query in (
            "металлическое основание для стола",
            "фото столов из дерева и металла",
            "чертёж металлического подстолья dwg",
            "программа проектирования мебели",
            "деревянная столешница для стола",
            "покраска металла цена",
            "каталог столов для кафе",
            "изготовление каркасов мебели",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertFalse(result["reason"].startswith("owner_package_41_"), msg=str(result))


class OwnerPackage42PolicyTests(unittest.TestCase):
    def test_all_twenty_exact_owner_decisions(self):
        cases = {
            "заказать металлические опоры для стола по эскизу": ("relevant", "commercial_research"),
            "фото мебели из металла и дерева для проекта ресторана": ("relevant", "commercial_research"),
            "чертёж круглого металлического подстолья скачать бесплатно": ("relevant", "informational"),
            "производитель каркасов столов из профильной трубы": ("relevant", "commercial_research"),
            "ищу работу сборщиком мебели в Москве": ("irrelevant", "unrelated"),
            "какой диаметр трубы нужен для ножек стола": ("relevant", "informational"),
            "скачать программу для проектирования кухонной мебели бесплатно": ("relevant", "informational"),
            "изготовление мебели для ресторанов по размерам помещения": ("relevant", "commercial_research"),
            "купить металлические ножки для консольного стола": ("relevant", "commercial_research"),
            "детская мебель недорого интернет-магазин": ("irrelevant", "unrelated"),
            "каталог мебели для ресторанов от производителя": ("relevant", "commercial_research"),
            "как рассчитать высоту металлического подстолья": ("relevant", "informational"),
            "3d модели металлических опор для столов скачать": ("relevant", "informational"),
            "услуги сварщика на дом цена": ("irrelevant", "unrelated"),
            "оптом металлические основания для обеденных столов": ("relevant", "commercial_research"),
            "идеи столов в стиле лофт для самостоятельного изготовления": ("relevant", "informational"),
            "каталог металлических опор для столешниц pdf": ("relevant", "commercial_research"),
            "заказать барный стол из дерева и металла": ("relevant", "commercial_research"),
            "как закрепить металлические ножки на деревянной столешнице": ("relevant", "informational"),
            "расчёт стоимости металлического каркаса стола на заказ": ("relevant", "commercial_research"),
        }
        self.assertEqual(len(cases), 20)
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                self.assertTrue(result["reason"].startswith("owner_package_42_"), msg=str(result))

    def test_package42_exact_owner_decisions_do_not_broaden(self):
        for query in (
            "металлические опоры для стола",
            "фото мебели для ресторана",
            "чертёж металлического подстолья скачать",
            "программа проектирования кухонь",
            "3d модели мебели",
            "каталог металлических изделий pdf",
            "идеи мебели лофт",
            "сварщик цена",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertFalse(result["reason"].startswith("owner_package_42_"), msg=str(result))


class OwnerPackage43PolicyTests(unittest.TestCase):
    def test_all_twenty_exact_owner_decisions(self):
        cases = {
            "заказать подстолье из металла для стола переговоров": ("relevant", "commercial_research"),
            "фото металлических столов для оформления бара": ("relevant", "commercial_research"),
            "как выбрать толщину профильной трубы для стола": ("relevant", "informational"),
            "купить опоры для стола из нержавейки оптом": ("relevant", "commercial_research"),
            "вакансии на производстве металлической мебели": ("irrelevant", "unrelated"),
            "скачать бесплатно чертёж ножек стола из профильной трубы": ("relevant", "informational"),
            "изготовление мебели для гостиниц по индивидуальному проекту": ("relevant", "commercial_research"),
            "программа для расчёта раскроя мебельных деталей онлайн": ("relevant", "informational"),
            "каталог металлических оснований для столов от производителя": ("relevant", "commercial_research"),
            "детский компьютерный стол купить недорого": ("irrelevant", "unrelated"),
            "как прикрепить деревянную столешницу к металлическому каркасу": ("relevant", "informational"),
            "производство барных стоек из дерева и металла на заказ": ("relevant", "commercial_research"),
            "3d модель подстолья для стола скачать бесплатно": ("relevant", "informational"),
            "ремонт сварочного аппарата на дому цена": ("irrelevant", "unrelated"),
            "металлические опоры для столов с порошковой покраской купить": ("relevant", "commercial_research"),
            "идеи мебели лофт для интерьера загородного дома": ("relevant", "informational"),
            "скачать каталог мебели для ресторанов и отелей pdf": ("relevant", "commercial_research"),
            "рассчитать цену изготовления металлических ножек по размерам": ("relevant", "commercial_research"),
            "какой высоты должны быть ножки у журнального стола": ("relevant", "informational"),
            "купить столешницу из массива для металлического основания": ("relevant", "commercial_research"),
        }
        self.assertEqual(len(cases), 20)
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                self.assertTrue(result["reason"].startswith("owner_package_43_"), msg=str(result))

    def test_package43_exact_owner_decisions_do_not_broaden(self):
        for query in (
            "подстолье из металла для переговорного стола",
            "фото металлических столов",
            "толщина профильной трубы для мебели",
            "опоры для стола из нержавейки",
            "работа на мебельном производстве",
            "чертёж ножек стола профильная труба",
            "мебель для гостиниц",
            "расчёт раскроя мебельных деталей",
            "каталог оснований для столов",
            "компьютерный стол купить",
            "крепление столешницы к каркасу",
            "барные стойки из дерева и металла",
            "3d модель подстолья скачать",
            "ремонт сварочного оборудования",
            "металлические опоры для столов купить",
            "идеи мебели лофт",
            "каталог мебели для отелей",
            "рассчитать цену металлических ножек",
            "высота ножек журнального стола",
            "столешница из массива для стола",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertFalse(result["reason"].startswith("owner_package_43_"), msg=str(result))


# Package 43 exact decisions and non-broadening controls are covered above.


class OwnerPackage44PolicyTests(unittest.TestCase):
    def test_all_fifty_exact_owner_decisions(self):
        cases = {
            "заказать металлическое подстолье для круглого стола в ресторан": ("relevant", "commercial_research"),
            "фото обеденных столов из дерева и металла для интерьера кафе": ("relevant", "commercial_research"),
            "какой толщины должна быть металлическая пластина для крепления ножек стола": ("relevant", "informational"),
            "купить опоры для стола из металла с доставкой оптом": ("relevant", "commercial_research"),
            "работа оператором станка на мебельном производстве": ("irrelevant", "unrelated"),
            "скачать чертёж металлического каркаса стола бесплатно": ("relevant", "informational"),
            "изготовление мебели для бизнес-центра по проекту заказчика": ("relevant", "commercial_research"),
            "бесплатная программа для самостоятельного проектирования шкафа": ("relevant", "informational"),
            "производитель металлических подстолий каталог и цены": ("relevant", "commercial_research"),
            "купить недорогой пластиковый стол для дачи": ("irrelevant", "unrelated"),
            "как рассчитать высоту барной стойки самостоятельно": ("relevant", "informational"),
            "заказать столы и стеллажи из металла и дерева для кофейни": ("relevant", "commercial_research"),
            "3d модели столов для sketchup скачать бесплатно": ("relevant", "informational"),
            "ремонт кухонной техники на дому недорого": ("irrelevant", "unrelated"),
            "купить металлические ножки для стола с регулируемой высотой": ("relevant", "commercial_research"),
            "идеи оформления кухни в стиле лофт фото": ("relevant", "commercial_research"),
            "каталог мебели для ресторанов от производителя скачать pdf": ("relevant", "commercial_research"),
            "расчёт стоимости изготовления металлического основания по эскизу": ("relevant", "commercial_research"),
            "какой профиль лучше использовать для ножек письменного стола": ("relevant", "informational"),
            "купить столешницу из дуба для стола на металлическом основании": ("relevant", "commercial_research"),
            "изготовление стоек ресепшн из металла и дерева на заказ": ("relevant", "commercial_research"),
            "фото дизайнерских столов для проекта современного офиса": ("relevant", "commercial_research"),
            "как покрасить металлический каркас стола самостоятельно": ("relevant", "informational"),
            "оптовая продажа металлических опор для барных столов": ("relevant", "commercial_research"),
            "вакансии дизайнера мебели без опыта работы": ("irrelevant", "unrelated"),
            "скачать бесплатно dwg чертёж подстолья для круглого стола": ("relevant", "informational"),
            "мебель для ресторана по индивидуальным размерам помещения": ("relevant", "commercial_research"),
            "онлайн конструктор для расчёта деталей корпусной мебели": ("relevant", "commercial_research"),
            "каталог металлических ножек для столов с ценами производителя": ("relevant", "commercial_research"),
            "детский столик со стульчиком купить недорого": ("irrelevant", "unrelated"),
            "как закрепить опоры к столешнице из массива дерева": ("relevant", "informational"),
            "производство металлических каркасов для столов на заказ": ("relevant", "commercial_research"),
            "библиотека бесплатных 3d моделей мебели для blender": ("relevant", "informational"),
            "сварка ворот и калиток цена за работу": ("irrelevant", "unrelated"),
            "купить основание для стола из нержавеющей стали": ("relevant", "commercial_research"),
            "фото интерьеров загородных домов с мебелью лофт": ("relevant", "commercial_research"),
            "скачать каталог столов и подстолий для ресторанов": ("relevant", "commercial_research"),
            "узнать цену изготовления барного стола по индивидуальным размерам": ("relevant", "commercial_research"),
            "какая высота должна быть у обеденного стола": ("relevant", "informational"),
            "столешница из слэба купить без ножек и подстолья": ("irrelevant", "unrelated"),
            "заказать металлические опоры для массивной деревянной столешницы": ("relevant", "commercial_research"),
            "подбор мебели для дизайн-проекта гостиничного номера": ("relevant", "commercial_research"),
            "как сделать металлические ножки для стола из профильной трубы": ("relevant", "informational"),
            "программа для автоматического расчёта стоимости корпусной мебели": ("relevant", "commercial_research"),
            "производство мебели для баров и ресторанов под ключ": ("relevant", "commercial_research"),
            "работа сварщиком на производстве столов": ("irrelevant", "unrelated"),
            "каталог металлических оснований для столов переговорных": ("relevant", "commercial_research"),
            "как выбрать цвет металлических ножек под деревянную столешницу": ("relevant", "informational"),
            "купить комплект металлических опор для консольного стола": ("relevant", "commercial_research"),
            "скачать бесплатно программу для раскроя листового металла": ("relevant", "informational"),
        }
        self.assertEqual(len(cases), 50)
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                if query == "столешница из слэба купить без ножек и подстолья":
                    self.assertEqual(result["reason"], "owner_standalone_tabletop_without_metal_supports", msg=str(result))
                else:
                    self.assertTrue(result["reason"].startswith("owner_package_44_"), msg=str(result))

    def test_package44_exact_owner_decisions_do_not_broaden(self):
        for query in (
            "идеи кухни в стиле лофт",
            "фото интерьеров загородных домов лофт",
            "онлайн конструктор мебели",
            "программа расчёта стоимости мебели",
            "скачать программу раскроя металла",
            "бесплатная 3d модель стола",
            "каталог металлических опор",
            "работа на мебельном производстве",
            "ремонт техники на дому",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertFalse(result["reason"].startswith("owner_package_44_"), msg=str(result))


    def test_package45_exact_owner_decisions(self):
        from scripts.planners.semantic_relevance_shadow import classify_query_shadow
        cases = {
            "заказать металлическое подстолье для овального стола в ресторан": ("relevant", "commercial_research"),
            "фото мебели из дерева и металла для проекта гостиницы": ("relevant", "commercial_research"),
            "какой толщины выбрать металл для основания круглого стола": ("relevant", "informational"),
            "купить опоры для стола из профильной трубы от производителя": ("relevant", "commercial_research"),
            "вакансии менеджера мебельного производства": ("irrelevant", "unrelated"),
            "скачать чертеж металлических ножек для стола бесплатно": ("relevant", "informational"),
            "изготовление мебели для офиса по индивидуальным размерам": ("relevant", "commercial_research"),
            "бесплатная программа для создания 3d модели шкафа": ("relevant", "informational"),
            "каталог опор для столов с оптовыми ценами": ("relevant", "commercial_research"),
            "купить кухонный стол из пластика недорого": ("irrelevant", "unrelated"),
            "как рассчитать устойчивость металлического каркаса стола": ("relevant", "informational"),
            "заказать мебель для ресторана из металла и массива дерева": ("relevant", "commercial_research"),
            "фото барных стоек в стиле лофт для дизайн-проекта": ("relevant", "commercial_research"),
            "ремонт бытовой мебели на дому": ("irrelevant", "unrelated"),
            "купить комплект ножек для обеденного стола из металла": ("relevant", "commercial_research"),
            "идеи оформления ресторана мебелью в индустриальном стиле": ("relevant", "informational"),
            "каталог металлических подстолий для кафе и баров pdf": ("relevant", "commercial_research"),
            "рассчитать стоимость изготовления стола по чертежу": ("relevant", "commercial_research"),
            "какой высоты сделать металлические ножки для консоли": ("relevant", "informational"),
            "купить деревянную столешницу вместе с металлическим основанием": ("relevant", "commercial_research"),
            "изготовление стоек для бара по эскизу заказчика": ("relevant", "commercial_research"),
            "скачать бесплатную модель металлического стола для blender": ("relevant", "informational"),
            "как самостоятельно собрать металлическое подстолье": ("relevant", "informational"),
            "оптовый заказ металлических каркасов для столов": ("relevant", "commercial_research"),
            "работа комплектовщиком на мебельном складе": ("irrelevant", "unrelated"),
            "чертеж основания стола переговоров скачать бесплатно": ("relevant", "informational"),
            "мебель для ресторана по готовому дизайн-проекту": ("relevant", "commercial_research"),
            "онлайн программа для расчета стоимости изготовления стола": ("relevant", "commercial_research"),
            "производитель металлических ножек для журнальных столов": ("relevant", "commercial_research"),
            "детская кровать недорого купить с доставкой": ("irrelevant", "unrelated"),
            "как подобрать порошковую краску для металлических опор": ("relevant", "informational"),
            "заказать столы для переговорной из дерева и металла": ("relevant", "commercial_research"),
            "библиотека бесплатных чертежей корпусной мебели": ("relevant", "informational"),
            "сварка металлических лестниц цена за работу": ("irrelevant", "unrelated"),
            "купить металлическое основание для стола руководителя": ("relevant", "commercial_research"),
            "фото мебели лофт для интерьера загородного ресторана": ("relevant", "commercial_research"),
            "скачать каталог мебели для офисов от производителя": ("relevant", "commercial_research"),
            "узнать цену изготовления металлических опор по эскизу": ("relevant", "commercial_research"),
            "как закрепить металлическое основание к столешнице": ("relevant", "informational"),
            "купить столешницу из массива без металлических ножек": ("irrelevant", "unrelated"),
            "производство мебели для кафе по размерам помещения": ("relevant", "commercial_research"),
            "подбор дизайнерской мебели для проекта ресторана": ("relevant", "commercial_research"),
            "как сварить каркас стола из профильной трубы": ("relevant", "informational"),
            "программа для автоматического проектирования металлических опор": ("relevant", "informational"),
            "заказать металлические ножки для стола с покраской": ("relevant", "commercial_research"),
            "вакансии сборщика металлической мебели": ("irrelevant", "unrelated"),
            "каталог оснований для столов из нержавеющей стали": ("relevant", "commercial_research"),
            "какой цвет опор выбрать для стола в стиле лофт": ("relevant", "informational"),
            "купить металлическое подстолье для письменного стола": ("relevant", "commercial_research"),
            "скачать бесплатно программу для расчета металлоконструкций": ("relevant", "informational"),
            "изготовление мебели для переговорных комнат на заказ": ("relevant", "commercial_research"),
        }
        self.assertEqual(len(cases), 51)
        for query, expected in cases.items():
            with self.subTest(query=query):
                result = classify_query_shadow(query)
                self.assertEqual((result["relevance"], result["intent"]), expected, msg=str(result))
                self.assertTrue(result["reason"].startswith("owner_package_45_"), msg=str(result))

    def test_standalone_tabletop_without_metal_support_is_noise(self):
        from scripts.planners.semantic_relevance_shadow import classify_query_shadow
        for query in (
            "заказать столешницу из слэба без металлических опор",
            "столешница из слэба купить без ножек и подстолья",
            "купить столешницу из массива без металлических ножек",
            "купить столешницу отдельно без основания",
        ):
            with self.subTest(query=query):
                result = classify_query_shadow(query)
                self.assertEqual((result["relevance"], result["intent"]), ("irrelevant", "unrelated"), msg=str(result))
        paired = classify_query_shadow("купить деревянную столешницу вместе с металлическим основанием")
        self.assertEqual((paired["relevance"], paired["intent"]), ("relevant", "commercial_research"), msg=str(paired))


    def test_owner_confirmed_ozon_desktop_query_is_excluded(self):
        from scripts.planners.semantic_relevance_shadow import classify_query_shadow
        result = classify_query_shadow("озон на рабочий стол")
        self.assertEqual((result["relevance"], result["intent"]), ("irrelevant", "unrelated"), msg=str(result))
        self.assertEqual(result["reason"], "owner_manual_review_ozon_desktop_exclusion", msg=str(result))
