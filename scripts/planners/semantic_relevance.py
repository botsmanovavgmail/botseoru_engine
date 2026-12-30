"""Conservative relevance, intent and segment classification for Metalliano."""
from __future__ import annotations
import re

IRRELEVANT_PATTERNS = (
    (r"^(?!.*\b(?:гарнитур\w*|мебел\w*|столешниц\w*|фасад\w*|шкаф\w*|стол\w*|стул\w*|полк\w*|тумб\w*|диван\w*|кресл\w*|кроват\w*|углов\w*\s+кухн\w*)\b)(?!(?=.*\bтелевизор\w*\b)(?=.*\b(?:дизайн|интерьер|планиров\w*|гостин\w*)\b))(?=.*\b(?:тюл\w*|занавеск\w*|штор\w*|час(?:ы|ов|ам|ами|ах)|телевизор\w*|телевизионн\w*|арк\w*)\b)(?=.*\bкухн\w*\b)", "kitchen_accessory_or_appliance_not_furniture"),
    (r"^(?!.*\b(?:мебел\w*|гарнитур\w*|столешниц\w*|шкаф\w*|тумб\w*)\b)(?=.*\b(?:озон|ozon|авито)\b)(?=.*\b(?:мойк\w*|раковин\w*)\b)(?=.*\bкухн\w*\b)", "marketplace_kitchen_sink_not_furniture"),
    (r"^(?!.*\b(?:гарнитур\w*|мебел\w*|столешниц\w*|фасад\w*|шкаф\w*|стол\w*|стул\w*)\b)(?:\b(?:ресторан\w*|кафе|отел\w*|гостиниц\w*)\b.*\b(?:кухн\w*|повар\w*|меню|блюд\w*)\b|\b(?:кухн\w*|повар\w*|меню|блюд\w*)\b.*\b(?:ресторан\w*|кафе|отел\w*|гостиниц\w*)\b)", "restaurant_or_hospitality_not_furniture"),
    (r"\b(?:ваканс\w*|работ\w*|работник\w*|повар\w*|зарплат\w*|резюме|персонал)\b.{0,50}\bкухн\w*\b|\bкухн\w*\b.{0,50}\b(?:ваканс\w*|работ\w*|работник\w*|повар\w*|зарплат\w*|резюме|персонал)\b", "kitchen_employment_not_furniture"),
    (r"\b(?:блюд\w*|рецепт\w*|торт\w*|выпечк\w*|салат\w*|кулинар\w*|приготовлени\w*)\b.{0,50}\bкухн\w*\b|\bкухн\w*\b.{0,50}\b(?:блюд\w*|рецепт\w*|торт\w*|выпечк\w*|салат\w*|кулинар\w*|приготовлени\w*)\b", "food_content_not_furniture"),
    (r"\b(?:итальянск\w*|японск\w*|французск\w*|корейск\w*|белорусск\w*|молдавск\w*|кавказск\w*|турецк\w*|татарск\w*|узбекск\w*|армянск\w*|сербск\w*|греческ\w*|индийск\w*|мексиканск\w*|азиатск\w*|европейск\w*|бурятск\w*|чеченск\w*|восточн\w*)\s+кухн\w*\b", "national_cuisine_not_furniture"),
    (r"\b(?:программ\w*|приложени\w*|планировщик\w*|конструктор)\b.{0,50}\b(?:кухн\w*|кухонн\w*)\b|\b(?:кухн\w*|кухонн\w*)\b.{0,50}\b(?:программ\w*|приложени\w*|планировщик\w*|конструктор)\b", "kitchen_design_software_not_furniture"),
    (r"\bобо\w*\b(?=.*\bспальн\w*\b)(?=.*\bгостин\w*\b)(?=.*\bкухн\w*\b)", "multi_room_wallpaper_query_not_furniture"),
    (r"\b(?:слева|справа)\s+стоит\s+стол\w*\b|\bстол\w*\s+(?:слева|справа)\s+стоит\b", "table_position_sentence_not_product"),
    (r"\bкупи\s+стол\s+прихож\w*\b", "voice_command_fragment_not_product"),
    (r"\bчерн\w*\s+спис\w*\b", "blacklist_not_color"),
    (r"\bпаспортн\w*\s+стол\w*\b", "government_service"),
    (r"\b(?:праздничн\w*|новогодн\w*)\s+стол\w*\b", "food_or_holiday_table"),
    (r"\b(?:салат\w*|рецепт\w*|закуск\w*|бутерброд\w*|фрукт\w*|блюд\w*|меню)\b.*\bстол\w*\b|\bстол\w*\b.*\b(?:салат\w*|рецепт\w*|закуск\w*|бутерброд\w*|блюд\w*)\b", "food_table_queries"),
    (r"\b(?:что\s+приготовить|сервировк\w*|накрыт\w*|скатерт\w*)\b.*\bстол\w*\b", "food_table_setting"),
    (r"\b(?:стол\w*\s+(?:на\s+)?(?:день|дне)\s+рождени\w*|стол\w*\s+на\s+новый\s+год)\b", "holiday_table_setting"),
    (r"\bдиет\w*\s+стол\b|\bстол\s+(?:номер\s*)?\d+\s+диет\w*\b|^\s*стол\s+(?:номер\s*)?\d+(?:\s+\d+)*\s*$", "medical_diet_table"),
    (r"\b(?:стол\s+филиппин\w*|шведск\w*\s+стол|молочн\w*\s+кухн\w*|русск\w*\s+кухн\w*|грузинск\w*\s+кухн\w*|китайск\w*\s+кухн\w*|вьетнамск\w*\s+кухн\w*|национальн\w*\s+кухн\w*|домашн\w*\s+кухн\w*)\b", "cuisine_not_furniture"),
    (r"\b(?:адск\w*\s+кухн\w*|кухн\w*\s+(?:онлайн|наизнанку|актер\w*|песн\w*|все\s+серии|все\s+сезон\w*|\d+\s+сезон\w*)|видео\s+кухн\w*)\b", "media_content"),
    (r"\b(?:кухн\w*\s+блюд\w*|кухн\w*\s+салат\w*|(?:просто\s+)?кухн\w*\s+рецепт\w*)\b", "food_content"),
    (r"\b(?:мам[аыуе]|жен[ауые]|девушк\w*|муж\w*)\s+на\s+кухн\w*\b", "people_or_media_content"),
    (r"\b(?:скачат\w*|скачать|загрузить)\b.*\bкухн\w*\b|\bкухн\w*\b.*\b(?:скачат\w*|загрузить)\b", "digital_download_content"),
    (r"\bкухн\w*\b.*\b(?:хорошем|высоком)\s+качеств\w*\b|\b(?:картинк\w*|фото)\b.*\bкухн\w*\b.*\b(?:бесплатн\w*|качеств\w*)\b", "kitchen_image_content"),
    (r"\b(?:рабоч\w*\s+)?стол\w*\s+(?:бесплатн\w*|(?:в\s+)?(?:хорошем|высоком)\s+качеств\w*)\b|\b(?:стол\w*\s+картинк\w*|качеств\w*\s+(?:рабоч\w*\s+)?стол\w*|(?:на\s+)?стол\w*\s+скачать(?:\s+бесплатн\w*)?)\b", "digital_or_download_content"),
    (r"^\s*кухн\w*\s+\d+(?:\s+\d+)*\s*$", "numbered_noise"),
    (r"\b(?:сколько\s+стол\w*|сколько\s+грамм\s+в\s+стол\w*|стол\w*\s+ложк\w*\s+мл|суть\s+стол\w*|день\s+стол\w*|стол\w*\s+года)\b", "measurement_or_non_product_noise"),
    (r"\b(?:стол\w*\s+на\s+20\d{2}(?:\s+год)?|сидим\s+за\s+столом|телефон\s+на\s+столе)\b", "generic_situation_or_event"),
    (r"\b(?:под|со|с|над|после)\s+стол\w*\b|\b(?:на\s+столе|за\s+столом)\s+(?:лежал\w*|стоял\w*|сидим)\b", "table_preposition_noise"),
    (r"\b(?:смесител\w*|вытяжк\w*|мойк\w*|раковин\w*|кран\w*|плит\w*|штор\w*|двер\w*|труб\w*|фартук\w*|скатерт\w*)(?:\s+\w+){0,3}\s+(?:для|на)\s+кухн\w*\b", "kitchen_fixture_not_furniture"),
    (r"\b(?:секс\w*|трах\w*|порно\w*|эротик\w*|интим\w*|милф\w*|сиськ\w*|жоп\w*|член\w*|вагин\w*|оргазм\w*|раком|еб[её]т\w*|гол(?:ая|ый|ое|ые)\s+(?:(?:на|у|за)\s+(?:кухн\w*|стол\w*)|(?:жен\w*|девушк\w*)))\b", "adult_content"),
    (r"\b(?:удал[её]нн\w*\s+рабоч\w*\s+стол\w*|remote\s+desktop|rdp|mstsc|anydesk|teamviewer|chrome\s+remote\s+desktop|vnc)\b|\b(?:настройк\w*|подключени\w*|удал[её]нн\w*\s+доступ\w*|удал[её]нн\w*\s+управлени\w*)\b.*\b(?:рабоч\w*\s+)?стол\w*", "remote_desktop_software"),
    (r"\b(?:виртуальн\w*|облачн\w*)\s+рабоч\w*\s+стол\w*|\bрабоч\w*\s+стол\w*\s+(?:виртуальн\w*|облачн\w*)", "virtual_desktop_software"),
    (r"\b(?:windows|виндовс|виндов|macos|linux|ubuntu|андроид\\w*|android\\w*|ios)\b.*\b(?:рабоч\w*\s+)?стол\w*|\bрабоч\w*\s+стол\w*.*\b(?:windows|виндовс|macos|linux|ubuntu|android|андроид|ios)\b|\bстол\w*\s+windows\b", "computer_desktop"),
    (r"\b(?:рабоч\w*\s+стол\w*.*(?:не\s+загружа\w*|не\s+работа\w*|завис\w*|пропал\w*|черн\w*\s+экран)|черн\w*\s+экран\w*.*рабоч\w*\s+стол\w*)\b", "computer_desktop_error"),
    (r"\b(?:переключени\w*|создани\w*|нескольк\w*|виртуальн\w*)\s+(?:между\s+)?рабоч\w*\s+стол\w*|\bпанел\w*\s+задач\w*", "virtual_desktop_software"),
    (r"\b(?:ярлык\w*|знач\w*|иконк\w*|виджет\w*)\b.*\bстол\w*|\b(?:режим|настройк\w*|параметр\w*|свойств\w*|персонализац\w*|оформлени\w*)\s+(?:рабоч\w*\s+)?стол\w*", "computer_desktop_ui"),
    (r"\b(?:экран\w*\s+рабоч\w*\s+стол\w*|рабоч\w*\s+стол\w*\s+(?:на\s+компьютере|компьютера|на\s+экране\s+компьютера))\b", "computer_desktop"),
    (r"\b(?:рабоч\w*\s+)?стол\w*\s+(?:1920\s*[xх×]\s*1080|4k|full\s*hd)\b|\b(?:обо\w*|заставк\w*|картинк\w*|фон\w*)\b.*\b(?:рабоч\w*\s+)?стол\w*|\bстол\w*\s+(?:обо\w*|заставк\w*|картинк\w*)\s+(?:на\s+)?(?:экран\w*|монитор\w*)\b", "desktop_wallpaper"),
    (r"\b(?:мод\w*\s+на\s+мебел\w*|мебел\w*\s+(?:для\s+)?(?:майнкрафт|minecraft|роблокс|roblox|sims|симс)|пылесос\w*\s+для\s+мебел\w*)\b", "game_or_appliance_not_furniture"),
    (r"\bновогодн\w*\s+кругл\w*\s+стол\w*\b", "irrelevant_ambiguous_phrase"),
    (r"\b(?:многие|многого|многом)\s+мебел\w*\b|\bмногом\s+много\s+мебел\w*\b", "wordstat_noise"),
    (r"\bмаленьк\w*\s+мал\w*\s+кухн\w*\b", "malformed_wordstat_phrase"),
    (r"\bгостиный\s+кухня\s+школа\b", "malformed_wordstat_phrase"),
    (r"\b(?:суть|вопрос\w*|участник\w*|участие|проведени\w*|организаци\w*|групп\w*|дети|корол\w*|рыцар\w*|работ\w*)\s+кругл\w*\s+стол\w*\b|\bза\s+кругл\w*\s+стол\w*\s+(?:сид\w*|оказал\w*|собрал\w*)\b", "round_table_event_or_discussion"),
    (r"\b(?:на\s+столе\s+стоит|на\s+столе\s+стоял\w*|чай\s+стоит\s+на\s+столе|чашк\w*\s+стоит\s+на\s+столе|стакан\w*\s+стоит\s+на\s+столе|телевизор\w*\s+стоит\s+на\s+столе|ламп\w*\s+стоит\s+на\s+столе|картинк\w*\s+стоит\s+на\s+столе|кружк\w*\s+стоит\s+на\s+столе|букет\w*\s+стоит\s+на\s+столе|бутылк\w*\s+стоит\s+на\s+столе|компот\w*\s+стоит\s+на\s+столе|компьютер\w*\s+стоит\s+на\s+столе|человек\w*\s+стоит\s+на\s+столе|рук\w*\s+стоит\s+на\s+столе|тел\w*\s+стоит\s+на\s+столе|картин\w*\s+стоит\s+на\s+столе)\b", "table_scene_or_sentence"),
    (r"\b(?:где\s+стоит\s+стол|какой\s+стол\s+стоит|в\s+комнате\s+стоит\s+стол|на\s+кухне\s+стоит\s+стол|в\s+углу\s+стоит\s+стол|напротив\s+стола\s+стоит|стол\s+стоит\s+(?:у\s+окна|на\s+полу|рядом\s+с\s+окном)|стой\s+сиди\s+стол|стоит\s+на\s+столе\s+под)\b", "table_scene_or_sentence"),
    (r"\b(?:лучшие|какие|какая)\s+обо\w*\s+(?:лучше\s+)?для\s+кухн\w*\b|\b(?:нож\w*|разделочн\w*\s+доск\w*|доск\w*)\s+(?:для\s+)?кухн\w*\b|\bлучшие\s+ножи\s+для\s+кухн\w*\b|\bразделочн\w*\s+доск\w*\b.*\bкухн\w*\b|\bкругл\w*\s+салфетк\w*\s+на\s+стол\w*\b", "kitchen_accessory_or_decoration"),
    (r"\b(?:гостиная\s+кухня\s+ванна|кухня\s+ванная\s+спальня\s+гостиная|гостиная\s+санузел\s+кухня\s+спальня|кухня\s+санузел\s+с\s+гостиной|помещения\s+гостиная\s+спальня\s+кухня|квартира\s+гостиная\s+прихожая\s+кухня)\b.*\bна\s+английском\b", "translation_or_room_list_noise"),
    (r"\b(?:перегородк\w*|мойк\w*)\b.*\b(?:между\s+кухн\w*\s+и\s+гостин\w*|под\s+углов\w*\s+кухн\w*)\b", "non_furniture_kitchen_fixture_or_partition"),
    (r"\b(?:предложени\w*|составить\s+предложени\w*|падеж|на\s+английском(?:\s+язык\w*)?|на\s+букву|русский\s+язык|какая\s+сила)\b.*\bстол\w*\b|\bстол\w*\b.*\b(?:на\s+английском|на\s+букву|падеж|составить\s+предложени\w*|какая\s+сила)\b", "language_or_grammar_exercise"),
    (r"\b(?:стол\w*\s+стоит\s+(?:у\s+стен\w*|у\s+окн\w*|рядом|напротив|перед|боком|в\s+начале|в\s+центре|на\s+террас\w*|на\s+горизонтальн\w*)|(?:у\s+стен\w*|около\s+окн\w*|посреди\s+комнат\w*|посередине\s+комнат\w*|в\s+середине\s+комнат\w*|передо\s+мной)\s+стоит\s+стол\w*|(?:мой\s+)?стол\w*\s+стоит\s+(?:возле\s+окна|у\s+стены)|стол\w*\s+стоит\s+[а-яё]{2,}|стоит\s+\w+\s+на\s+стол\w*|(?:посреди|посередине|по\s+середине)\s+стол\w*\s+стоит|на\s+горизонтальн\w*\s+стол\w*\s+стоит|стоит\s+или\s+лежит\s+на\s+стол\w*|лежит\s+стоит\s+сидит\s+на\s+стол\w*|стоит\s+на\s+стол\w*\s+обед)\b|\b\w+\s+стоит\s+(?:на|за|перед|у)\s+стол\w*\b", "table_scene_or_sentence"),
    (r"\b(?:что\s+обычно|что)\s+стоит\s+на\s+стол\w*\b|\b(?:продукт\w*|еда|напиток|водк\w*)\b.*\b(?:купленн\w*|стоит|лежит)\b.*\bстол\w*\b", "table_scene_or_sentence"),
    (r"\b(?:штор\w*|люстр\w*|двер\w*)\b.*\b(?:спальн\w*|гостин\w*|кухн\w*)\b|обо\w*.*\b(?:спальн\w*|гостин\w*)\b(?!.*\bкухн\w*)", "room_decoration_or_fixture_not_furniture"),
    (r"\b(?:сериал\w*|смотреть|фильм\w*|серия|сезон\w*)\b", "media_content"),
)
BRAND_PATTERNS = (
    (r"\bбольшой\s+стол\b.*\b(?:сайт|официальн\w*|каталог\w*|адрес\w*|телефон\w*|магазин\w*|отзыв\w*)\b|\b(?:сайт|официальн\w*|каталог\w*|адрес\w*|телефон\w*|магазин\w*|отзыв\w*)\b.*\bбольшой\s+стол\b", "brand_furniture_retailer_bolshoy_stol"),
    (r"\bбелорусск\w*\s+мебел\w*\b.*\bмагазин\w*\b.*\bофициальн\w*\s+сайт\b|\bофициальн\w*\s+сайт\b.*\bмагазин\w*\b.*\bбелорусск\w*\s+мебел\w*\b", "brand_belarus_furniture_retail_chain"),
    (r"\bкухн\w*\s+москвы\b.*\b(?:сайт|официальн\w*|каталог\w*|адрес\w*|телефон\w*|магазин\w*|отзыв\w*)\b|\b(?:сайт|официальн\w*|каталог\w*|адрес\w*|телефон\w*|магазин\w*|отзыв\w*)\b.*\bкухн\w*\s+москвы\b", "brand_furniture_kitchens_moscow"),
    (r"\b(?:беккер|бекер|бейкер|becker|bekker|baker)\b.*\b(?:кухн\w*|кухонн\w*\s+фабрик\w*)\b|\b(?:кухн\w*|кухонн\w*\s+фабрик\w*)\b.*\b(?:беккер|бекер|бейкер|becker|bekker|baker)\b", "brand_furniture_manufacturer"),
    (r"\b(?:nova|нова)\s+кухн\w*\b|\bкухн\w*\s+(?:nova|нова)\b", "brand_furniture_manufacturer"),
    (r"\b(?:premium\s+sofa|премиум\s+софа)\b", "brand_furniture_manufacturer"),
    (r"\bкухни[\s-]*лебеди\b", "brand_furniture_manufacturer"),
    (r"\b(?:sura|сура)\b.*\b(?:кухн\w*|официальн\w*|сайт|каталог)\b|\b(?:кухн\w*|официальн\w*|сайт|каталог)\b.*\b(?:sura|сура)\b", "brand_furniture_manufacturer"),
    (r"\bскиф\b.*\b(?:столешниц\w*|мебел\w*\s+щит\w*)\b|\b(?:столешниц\w*|мебел\w*\s+щит\w*)\b.*\bскиф\b", "brand_furniture_manufacturer"),
    (r"\bкедр\b.*\bстолешниц\w*\b|\bстолешниц\w*\b.*\bкедр\b", "brand_furniture_manufacturer"),
    (r"\b(?:юта|uta)\b.*\b(?:мебел\w*|фабрик\w*)\b|\b(?:мебел\w*|фабрик\w*)\b.*\b(?:юта|uta)\b", "brand_furniture_manufacturer"),
    (r"\bцарь[\s-]+мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\bсокруз\b.*\b(?:кузнецк|мебел\w*)\b|\b(?:кузнецк|мебел\w*)\b.*\bсокруз\b", "brand_furniture_manufacturer"),
    (r"\b(?:dantone\s+home|danton\s+home|дантон\s+хоум)\b", "brand_furniture_manufacturer"),
    (r"\bсв[\s-]*мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\b(?:кухн\w*\s+зов|зов\s+кухн\w*)\b", "brand_furniture_manufacturer"),
    (r"\bдядьков\w*\s+мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\b(?:три\s*я|трия)\b", "brand_furniture_manufacturer"),
    (r"\b(?:мебельград|мебель\s+град)\b", "brand_furniture_manufacturer"),
    (r"\bсурск\w*\s+мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\bдик\s+мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\b(?:брв|brw)\s+мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\bмебел\w*\s+шара\b", "brand_furniture_manufacturer"),
    (r"\bправил\w*\s+мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\bкерулен(?:\s+мебел\w*)?\b", "brand_furniture_manufacturer"),
    (r"\bривалл\w*\b", "brand_furniture_manufacturer"),
    (r"\bярцев\w*\s+мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\bапогей\s+мягк\w*\s+мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\b(?:мебель\s*169|169\s*ру)\b", "brand_furniture_manufacturer"),
    (r"\bsv[\s-]*мебел\w*\b", "brand_furniture_manufacturer"),
    (r"\b(?:аскон\w*|askona)\b", "brand_furniture_manufacturer"),
    (r"\bмебел\w*\s+чернозем\w*\b", "brand_furniture_manufacturer"),
    (r"\bдом\s+кухни\s+москв\w*\b.*\b(?:адрес\w*|отзыв\w*|сайт|официальн\w*|телефон\w*)\b", "brand_furniture_manufacturer"),
    (r"\b(?:мебел\w*\s+шатур\w*|шатур\w*\s+мебел\w*)\b", "brand_furniture_manufacturer"),
    (r"\b(?:бтс|bts)\b.*\b(?:каталог|мебел\w*|сайт|официальн\w*)\b", "brand_furniture_manufacturer"),
    (r"\b(?:мария\s+кухн\w*|кухн\w*\s+мария)\b", "brand_furniture_manufacturer"),
    (
        r"\b(?:дом\s+столов|дом\s+мебели\s+нарвск\w*|нарвск\w*\s+дом\s+мебели|дом\s+мебели\s+для\s+вас|для\s+вас\s+дом\s+мебели|московск\w*\s+дом\s+мебели|дом\s+мебели\s+московск\w*|много\s+мебел\w*|нонтон|лазурит|хофф|hoff|шатура|дятьков\w*|пинскдрев|столплит|лером|трия|ангстрем|миасс\w*|артис|кмк|моон|moon|бест\s+мебел\w*|бестмебел\w*|белфан|сомов\w*|олмеко|давита|davita|давито|davito|эра\s+мебел\w*|эльба|миф\s+мебел\w*|браво\s+мебел\w*|бтс\s+мебел\w*|дсв\s+мебел\w*|боровичи\s+мебел\w*|мебел\w*\s+боровичи|аллея\s+мебел\w*|стильн\w*\s+кухн\w*|дисави|ардони|кузнецк\s+мебел\w*)\b|\b(?:мария\s+кухн\w*|кухн\w*\s+мария)\s+(?:официальн\w*|сайт|каталог)\b",
        "brand_furniture_manufacturer",
    ),
    (
        # Explicit named commercial entities found in the 707-query manual audit.
        # Require furniture or navigational context so generic words do not become brands.
        # Similar names remain separate alternatives (e.g. Вест / Веста; Дорс / Мистер Дорс).
        r"(?=.*\b(?:мебел\w*|кухн\w*|диван\w*|сайт|официальн\w*|каталог|адрес\w*|телефон\w*|магазин|фабрик\w*)\b)"
        r"\b(?:"
        r"купи\s+мебел\w*|ваша\s+мебел\w*|хоум\s+мебел\w*|арт\s+мебел\w*|"
        r"мебел\w*\s*169|169\s+мебел\w*|мебел\w*\s+век\w*|мебел\w*\s+корон\w*|корон\w*\s+мебел\w*|"
        r"мебел\w*\s+дядьков\w*|дядьков\w*\s+мебел\w*|мир\s+мебел\w*|"
        r"март\s+мебел\w*|мебел\w*\s+март\w*|сантан\s+мебел\w*|трио\s+мебел\w*|"
        r"виват\s+мебел\w*|мебел\w*\s+виват|балтик\w*\s+мебел\w*|апогей|"
        r"дон\s+мебел\w*|мебел\w*\s+дон|союз\s+мебел\w*|мебел\w*\s+союз|"
        r"баженов\w*|дантон\s+мебел\w*|любим\w*\s+мебел\w*|любим\w*\s+дом\s+мебел\w*|"
        r"уютн\w*\s+логик\w*|гуд\s+мебел\w*|вереск\s+мебел\w*|"
        r"мебел\w*\s+стиль|стиль\s+мебел\w*|альфа\s+мебел\w*|"
        r"перва\w*\s+мебел\w*|сканд\s+мебел\w*|стенд\s+мебел\w*|"
        r"гранд\s+мебел\w*|румик\w*\s+мебел\w*|дана\s+мебел\w*|"
        r"фант\w*\s+мебел\w*|мебел\w*\s+групп|босс\s+мебел\w*|"
        r"комфорт\s+мебел\w*|мега\s+мебел\w*|сбк\s+мебел\w*|"
        r"уют\s+мебел\w*|эстетик\w*\s+мебел\w*|сонум\s+мебел\w*|"
        r"просон\s+мебел\w*|стоп\s+мебел\w*|авангард\s+мебел\w*|"
        r"девит\w*\s+мебел\w*|вита\s+мебел\w*|нортон\s+мебел\w*|"
        r"ника\s+мебел\w*|анрекс\s+мебел\w*|гомельдрев|пуше\s+мебел\w*|"
        r"ск\s+мебел\w*|формул\w*\s+мебел\w*|миф\s+мебел\w*|"
        r"велес\s+мебел\w*|акватон|империал\s+мебел\w*|мун\s+мебел\w*|"
        r"форес\s+мебел\w*|громад\w*\s+мебел\w*|цвет\s+мебел\w*|"
        r"олиссис|olissys|лайф\s+мебел\w*|мебел\w*\s+лайф|кубан\w*\s+мебел\w*|"
        r"миас\w*\s+мебел\w*|ардони|ardoni|е1\s+мебел\w*|"
        r"ант\s+мебел\w*|7\s+карет\w*|молодечномебел\w*|"
        r"тиффани\s+мебел\w*|о\s*прайм|евроформ\w*|долин\w*\s+кухн\w*|"
        r"сайвал\w*|полярис|ладь\w*|квартет|мягк\w*\s+дом|"
        r"мебел\w*\s+(?:дана|гуд|босс|авангард|девит\w*|велес|миф|аквилон|арида|вита|веста?|дорс|нортон|комфорт|гранд|союз|мира|лайф|бруно|полярис|ладь\w*|квартет|вереск|стиль|е1|балтик\w*|империал|мун|форес|цвет|громад\w*|дядьков\w*|корон\w*)|кухни\s+для\s+людей|купи\s+кухни\b|мебел\w*\s*[-–]?\s*1|мебел\w*\s+мск|мск\s+мебел\w*|премиум\s+мебел\w*|мебел\w*\s+премиум|дисконт\s+мебел\w*|мебел\w*\s+дисконт|мебел\w*\s+москва\s+ру|mebelmoscow\.ru|миф\s+фабрик\w*\s+мебел\w*|алеся\s+мебел\w*|мебел\w*\s+алеся|мебел\w*\s+тиффани|клод\s+моне|карин\w*\s+мягк\w*\s+мебел\w*|мягк\w*\s+мебел\w*\s+карин\w*|бруно\s+мебел\w*|мебел\w*\s+бруно|мега\s+кухн\w*|любим\w*\s+кухн\w*|эра\s+магазин\w*\s+мебел\w*|магазин\w*\s+мебел\w*\s+эра|мебел\w*\s+россии|мебел\w*\s+рф|мебел\w*\s+ру|мебел\w*\s+ru|корона|аквилон|арида|"
        r"вест\s+мебел\w*|веста\s+мебел\w*|дорс\s+мебел\w*|"
        r"мистер\s+дорс|д\s*мебел\w*|мягко|кухн\w*\s+лебеди|"
        r"кухни\.?\s*ру|московск\w*\s+кухн\w*|кухн\w*\s+экспресс|"
        r"массив\s+и\s+я|лемана\s+про|тема\s+кухн\w*|"
        r"кухн\w*\s+анонс|кухн\w*\s+бобр|кухн\w*\s+форема|"
        r"кухн\w*\s+боярд|мастерск\w*\s+кухонь|"
        r"мебел\w*\s+виа|триглав\s+мебел\w*|карин\w*\s+мягк\w*\s+мебел\w*|"
        r"аврора\s+мягк\w*\s+мебел\w*|гудлак\s+мебел\w*|"
        r"кухн\w*\s+виват|мир\s+кухн\w*|мебел\w*\s+мира|мебел\w*\s+гранд"
        r")\b",
        "brand_furniture_commercial_entity",
    ),
)
NAVIGATIONAL_PATTERNS = (
    r"^авито\s+мебель$", r"^мебель\s+авито$", r"\bсайт\b",
    r"\bофициальн\w*\s+каталог\b", r"\bкаталог\s+официальн\w*\b",
    r"\bадрес\b", r"\bтелефон\b", r"\bофициальн\w*\b", r"\bавито\b", r"\b(?:озон|ozon|wildberries|wb)\b",
    r"\b(?:кухни?\s+мария|мария\s+кухни?)\b",
)
FURNITURE_TERMS = (
    "мебел", "кухонн", "столешниц", "шкаф", "гардероб", "диван", "стул",
    "кресл", "кроват", "тумб", "комод", "полк", "матрас", "фасад",
    "обеденн", "письменн", "компьютерн", "офисн", "складн", "для мастерской",
    "для кабинета", "для компьютера", "для двух мониторов", "для геймеров",
    "регулировкой высоты", "регулируемый", "гарнитур", "модульн", "готов",
    "встроенн", "встраиваем", "угловая кухня", "бильярдный стол",
    "детск", "раздвижн", "раскладн", "высок", "стояч", "стоя",
    "кругл", "журнальн", "стеклянн", "диаметр", "рабочая поверхность", "рабочая зона", "стол для рабочего места", "стол в комнату", "рабоч", "сборк", "монтаж",
    "бел", "черн", "больш", "стоячий стол", "стол стоя", "стол на кухню",
    "белый стол", "черный стол", "большой стол", "высота стола",
    "цвет стола", "масса стола", "качество стола", "компьютер стол",
    "лучший компьютер стол",
)
PRODUCT_CONTEXT = (
    "купить", "заказать", "цена", "стоимость", "каталог", "магазин",
    "производител", "размер", "габарит", "материал", "деревянн", "сколько стоит", "сколько стоят",
    "металлическ", "на заказ", "доставка", "фото", "виды", "модель", "куплю",
)
TRANSACTIONAL = ("купить", "куплю", "заказать", "заказ", "доставка", "в наличии")
COMMERCIAL_RESEARCH = ("цена", "стоимость", "сколько стоит", "сколько стоят", "каталог", "магазин", "производител", "отзывы", "сравнение")


def _result(relevance: str, intent: str, reason: str, segment: str = "content") -> dict[str, str]:
    return {"relevance": relevance, "intent": intent, "reason": reason, "segment": segment}


def _classify_query_base(query: str) -> dict[str, str]:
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


def _classify_query_package3(query: str) -> dict[str, str]:
    """Apply owner-approved semantic policy after high-priority relevance exclusions."""
    text = " ".join((query or "").casefold().split())
    result = _classify_query_base(query)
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


def _classify_query_package4(query: str) -> dict[str, str]:
    """Apply owner-approved packages 1–4 with explicit exclusions and B2B rules."""
    text = " ".join((query or "").casefold().split())
    result = _classify_query_package3(query)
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


def _classify_query_package5(query: str) -> dict[str, str]:
    """Apply owner-approved packages 1–5; preserve higher-priority exclusions and brands."""
    text = " ".join((query or "").casefold().split())
    result = _classify_query_package4(query) if "_classify_query_package4" in globals() else None
    if result is None:
        # Package 4 is currently the public wrapper immediately above this function.
        result = _classify_query_package3(query)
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



def _classify_query_package6(query: str) -> dict[str, str]:
    """Apply owner-approved package 6 price and financial intent rules."""
    text = " ".join((query or "").casefold().split())
    result = _classify_query_package5(query)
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



def _classify_query_package7(query: str) -> dict[str, str]:
    """Apply owner-approved package 7 furniture type/configuration rules."""
    text = " ".join((query or "").casefold().split())
    result = _classify_query_package6(query)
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



def classify_query_legacy(query: str) -> dict[str, str]:
    """Legacy oracle: apply owner-approved package 8 rules via the original wrapper chain."""
    text = " ".join((query or "").casefold().split())
    result = _classify_query_package7(query)
    if result.get("segment") == "brand" or result.get("relevance") == "irrelevant":
        return result
    if re.search(r"\b(?:рабоч\w*\s+стол\w*|стол\w*\s+(?:компьютер\w*|письменн\w*))\b", text):
        return result
    if re.search(r"\b(?:сайт|официальн\w*|адрес|телефон|каталог|магазин)\b", text):
        return result
        return result

    furniture_context = re.search(
        r"\b(?:мебел\w*|кухн\w*|кухонн\w*|диван\w*|шкаф\w*|кресл\w*|стул\w*|кроват\w*|тумб\w*|комод\w*|гарнитур\w*|матрас\w*|полк\w*|фасад\w*|столешниц\w*|интерьер\w*)\b",
        text,
    )
    if not furniture_context:
        return result

    # Explicit exclusion: outdated furniture trends and anti-trends.
    if re.search(r"\b(?:антитренд\w*|устаревш\w*\s+(?:тренд\w*|тенденц\w*)|вышедш\w*\s+из\s+мод\w*)\b", text):
        return _result("irrelevant", "unrelated", "owner_package_8_excluded_outdated_furniture_trends")

    # Informational subjects explicitly approved by the owner.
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
    # "Современная мебель" is a style-led potential-buyer query; the owner's
    # separate "современная и модная мебель" group is explicitly commercial.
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


# Public entry point delegates to the independently implemented ordered shadow engine.
def classify_query(query: str) -> dict[str, str]:
    """Classify a query with the parity-verified shadow pipeline."""
    from scripts.planners.semantic_relevance_shadow import classify_query_shadow

    return classify_query_shadow(query)
