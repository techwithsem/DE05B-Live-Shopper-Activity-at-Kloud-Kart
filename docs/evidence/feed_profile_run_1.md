# Feed profile: 895 files, 298 of them re-uploaded copies

### Runs (files grouped by landing time)

| run | first file | last file | files | data lines | seconds | events/s |
|---|---|---|---|---|---|---|
| 1 | events_000002_20261220T051717.csv | events_000897_20261220T054923.csv | 895 | 109718 | 1926 | 57.0 |

events/s = data lines / seconds between the first and last landing.

### File shape

| measure | files |
|---|---|
| all files | 895 |
| no header line | 23 |
| extra ab_variant column | 20 |
| byte-for-byte copy of an earlier file | 298 |

### Fields per data line

| fields | lines |
|---|---|
| '12' | 65180 |
| '13' | 1353 |
| '8' | 25 |
| '5' | 22 |
| '9' | 21 |
| '6' | 20 |
| '7' | 19 |
| '4' | 18 |
| '11' | 17 |
| '10' | 16 |

### Empty values (complete lines only)

| column | empty | share |
|---|---|---|
| event_id | 0 | 0.00% |
| event_time | 46 | 0.07% |
| session_id | 251 | 0.38% |
| customer_id | 27883 | 41.91% |
| product_id | 279 | 0.42% |
| category | 0 | 0.00% |
| event_type | 0 | 0.00% |
| quantity | 0 | 0.00% |
| unit_price | 75 | 0.11% |
| currency | 0 | 0.00% |
| device | 0 | 0.00% |
| city | 0 | 0.00% |

### event_type spellings

| value | lines |
|---|---|
| 'view' | 27976 |
| 'product_view' | 9515 |
| 'View' | 9290 |
| 'PAGE_VIEW' | 9245 |
| 'add_to_cart' | 5177 |
| 'cart_add' | 1783 |
| 'AddToCart' | 1715 |
| 'purchase' | 992 |
| 'PURCHASE' | 321 |
| 'checkout' | 309 |
| 'Purchase' | 308 |
| '' | 60 |

### What comes just before a purchase-like event

| pair | lines |
|---|---|
| "'purchase' after add_to_cart" | 498 |
| "'purchase' after view" | 435 |
| "'Purchase' after add_to_cart" | 162 |
| "'PURCHASE' after add_to_cart" | 157 |
| "'checkout' after add_to_cart" | 151 |
| "'checkout' after view" | 137 |
| "'PURCHASE' after view" | 136 |
| "'Purchase' after view" | 117 |
| "'purchase' after purchase" | 10 |
| "'Purchase' after purchase" | 3 |
| "'checkout' after purchase" | 3 |
| "'purchase' after " | 2 |
| "'PURCHASE' after purchase" | 2 |
| "'checkout' after " | 1 |

### category spellings

| value | lines | maps to |
|---|---|---|
| 'Phones and Accessories' | 20399 | Phones and Accessories |
| 'Groceries' | 15384 | Groceries |
| 'Appliances' | 15325 | Appliances |
| 'Fashion' | 15215 | Fashion |
| 'Phones and accessories' | 80 | Phones and Accessories |
| 'phones & accessories' | 70 | Phones and Accessories |
| 'fashion' | 68 | Fashion |
| 'Groceries ' | 58 | Groceries |
| 'PHONES AND ACCESSORIES' | 52 | Phones and Accessories |
| '' | 40 | ? |

### event_time shapes

| shape | lines |
|---|---|
| 'yyyy-mm-dd hh:mm:ss' | 53300 |
| 'iso with +00:00' | 8590 |
| 'epoch milliseconds' | 3656 |
| 'dd/mm/yyyy hh:mm' | 1054 |
| "other: ''" | 46 |
| "other: 'not_a_date'" | 45 |

lines whose time cannot be read in any layout: 192

### Lateness (landing minus event time)

| bucket | lines |
|---|---|
| in the future | 1 |
| 0 to 30 s | 63393 |
| 30 s to 2 min | 727 |
| 2 to 30 min | 2106 |
| 30 min to 2 h | 0 |
| 2 to 31 h | 272 |
| over 31 h | 0 |

### Median lateness by time shape

| shape | lines | median seconds |
|---|---|---|
| dd/mm/yyyy hh:mm | 1054 | 42.3 |
| epoch milliseconds | 3656 | 13.0 |
| iso with +00:00 | 8590 | 13.5 |
| yyyy-mm-dd hh:mm:ss | 53199 | 13.7 |

### currency

| value | lines |
|---|---|
| 'GHS' | 65825 |
| 'GHp' | 741 |
| '' | 125 |

### unit_price values that are not plain numbers

| value | lines | products |
|---|---|---|
| '' | 179 | 29 |
| '1,240.00' | 84 | 26 |
| 'GHS 240.00' | 111 | 29 |
| 'N/A' | 81 | 25 |
| 'null' | 78 | 24 |

### Different GHS prices per product_id

| prices | product ids |
|---|---|
| 1 | 204 |
| 2 | 6 |
| 26 | 1 |

### quantity by event type

| event type: quantity | lines |
|---|---|
| 'view: 1' | 55725 |
| 'add_to_cart: 1' | 6416 |
| 'add_to_cart: 2' | 1448 |
| 'purchase: 1' | 1424 |
| 'add_to_cart: 3' | 582 |
| 'purchase: 2' | 310 |
| 'add_to_cart: 5' | 186 |
| 'purchase: 3' | 143 |
| 'view: -2' | 99 |
| 'view: -1' | 96 |
| 'view: 0' | 90 |
| ': ' | 60 |
| 'purchase: 5' | 33 |
| 'view: ' | 16 |
| 'add_to_cart: 0' | 16 |
| 'add_to_cart: -2' | 15 |
| 'purchase: -2' | 12 |
| 'add_to_cart: -1' | 9 |
| 'purchase: -1' | 4 |
| 'purchase: 0' | 4 |
| 'add_to_cart: ' | 3 |

### product_id

| group | distinct ids | lines | smallest | largest |
|---|---|---|---|---|
| empty | 1 | 298 |  |  |
| seen 10 times or more | 26 | 66186 | 9001 | 9026 |
| seen under 10 times | 193 | 207 | 50016 | 59940 |

### event_id repeats

| kind | lines |
|---|---|
| 'first copy of an event_id' | 63002 |
| 'repeat in a later file, same content' | 39758 |
| 'repeat in a later file, different content' | 6621 |
| 'repeat in same file, same content' | 336 |
| 'repeat in same file, different content' | 1 |

### Reused event_id with different content

| what the line is | lines |
|---|---|
| 'unique content' | 6332 |
| 'copies another line of its own file' | 290 |

### Sessions by customer_id

| session kind | lines |
|---|---|
| 'signed in' | 13894 |
| 'guest' | 10106 |

### city

| value | lines |
|---|---|
| 'Accra' | 13390 |
| 'Kumasi' | 6791 |
| 'Lagos' | 6787 |
| 'Ho' | 6678 |
| 'Cape Coast' | 6629 |
| 'Takoradi' | 6616 |
| 'Sunyani' | 6574 |
| 'Tema' | 6518 |
| 'Tamale' | 6407 |
| '' | 158 |
| 'Accra, Greater Accra' | 31 |
| 'Lagos, Greater Accra' | 23 |
| 'Tema, Greater Accra' | 17 |
| 'Takoradi, Greater Accra' | 17 |
| 'Ho, Greater Accra' | 13 |
| 'Kumasi, Greater Accra' | 12 |
| 'Cape Coast, Greater Accra' | 12 |
| 'Tamale, Greater Accra' | 10 |
| 'Sunyani, Greater Accra' | 8 |

### device

| value | lines |
|---|---|
| 'android' | 33481 |
| 'mobile_web' | 11071 |
| 'ios' | 11045 |
| 'desktop' | 10953 |
| '' | 141 |

### Landing time minus file-name time, in whole hours

| hours | files |
|---|---|
| 0 | 895 |
