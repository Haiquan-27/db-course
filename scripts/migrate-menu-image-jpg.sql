-- Migrate t_menu_item.image_url suffix .png -> .jpg (idempotent)
UPDATE t_menu_item
SET image_url = CONCAT(SUBSTRING(image_url, 1, CHAR_LENGTH(image_url) - 4), '.jpg')
WHERE image_url LIKE '%.png';
