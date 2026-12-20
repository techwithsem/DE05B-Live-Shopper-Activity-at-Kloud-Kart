# Feed profile: 895 files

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
| '12' | 106905 |
| '13' | 2558 |
| '8' | 40 |
| '9' | 34 |
| '6' | 34 |
| '5' | 33 |
| '7' | 31 |
| '4' | 30 |
| '11' | 29 |
| '10' | 24 |

### Empty values (complete lines only)

| column | empty | share |
|---|---|---|
| event_id | 0 | 0.00% |
| event_time | 79 | 0.07% |
| session_id | 402 | 0.37% |
| customer_id | 45666 | 41.72% |
| product_id | 465 | 0.42% |
| category | 0 | 0.00% |
| event_type | 0 | 0.00% |
| quantity | 0 | 0.00% |
| unit_price | 122 | 0.11% |
| currency | 0 | 0.00% |
| device | 0 | 0.00% |
| city | 0 | 0.00% |

### event_type spellings

| value | lines |
|---|---|
| 'view' | 46047 |
| 'product_view' | 15672 |
| 'View' | 15256 |
| 'PAGE_VIEW' | 15174 |
| 'add_to_cart' | 8549 |
| 'cart_add' | 2914 |
| 'AddToCart' | 2826 |
| 'purchase' | 1633 |
| 'checkout' | 523 |
| 'PURCHASE' | 522 |
| 'Purchase' | 505 |
| '' | 97 |

### What comes just before a purchase-like event

| pair | lines |
|---|---|
| "'purchase' after purchase" | 648 |
| "'purchase' after add_to_cart" | 498 |
| "'purchase' after view" | 435 |
| "'checkout' after purchase" | 216 |
| "'PURCHASE' after purchase" | 202 |
| "'Purchase' after purchase" | 199 |
| "'Purchase' after add_to_cart" | 162 |
| "'PURCHASE' after add_to_cart" | 157 |
| "'checkout' after add_to_cart" | 151 |
| "'checkout' after view" | 137 |
| "'PURCHASE' after view" | 136 |
| "'Purchase' after view" | 117 |
| "'purchase' after " | 2 |
| "'checkout' after " | 1 |

### category spellings

| value | lines | maps to |
|---|---|---|
| 'Phones and Accessories' | 33600 | Phones and Accessories |
| 'Groceries' | 25244 | Groceries |
| 'Appliances' | 25213 | Appliances |
| 'Fashion' | 25065 | Fashion |
| 'Phones and accessories' | 134 | Phones and Accessories |
| 'phones & accessories' | 113 | Phones and Accessories |
| 'fashion' | 108 | Fashion |
| 'Groceries ' | 94 | Groceries |
| 'PHONES AND ACCESSORIES' | 84 | Phones and Accessories |
| '' | 63 | ? |

### event_time shapes

| shape | lines |
|---|---|
| 'yyyy-mm-dd hh:mm:ss' | 87693 |
| 'iso with +00:00' | 14117 |
| 'epoch milliseconds' | 6032 |
| 'dd/mm/yyyy hh:mm' | 1722 |
| "other: ''" | 79 |
| "other: 'not_a_date'" | 75 |

lines whose time cannot be read in any layout: 321

### Lateness (landing minus event time)

| bucket | lines |
|---|---|
| in the future | 1 |
| 0 to 30 s | 63393 |
| 30 s to 2 min | 727 |
| 2 to 30 min | 44688 |
| 30 min to 2 h | 141 |
| 2 to 31 h | 447 |
| over 31 h | 0 |

### Median lateness by time shape

| shape | lines | median seconds |
|---|---|---|
| dd/mm/yyyy hh:mm | 1722 | 63.0 |
| epoch milliseconds | 6032 | 22.0 |
| iso with +00:00 | 14117 | 22.1 |
| yyyy-mm-dd hh:mm:ss | 87526 | 22.3 |

### currency

| value | lines |
|---|---|
| 'GHS' | 108301 |
| 'GHp' | 1215 |
| '' | 202 |

### unit_price values that are not plain numbers

| value | lines | products |
|---|---|---|
| '' | 290 | 29 |
| '1,240.00' | 136 | 26 |
| 'GHS 240.00' | 184 | 29 |
| 'N/A' | 135 | 25 |
| 'null' | 125 | 24 |

### Different GHS prices per product_id

| prices | product ids |
|---|---|
| 1 | 204 |
| 2 | 6 |
| 26 | 1 |

### quantity by event type

| event type: quantity | lines |
|---|---|
| 'view: 1' | 91661 |
| 'add_to_cart: 1' | 10570 |
| 'add_to_cart: 2' | 2400 |
| 'purchase: 1' | 2344 |
| 'add_to_cart: 3' | 945 |
| 'purchase: 2' | 516 |
| 'add_to_cart: 5' | 302 |
| 'purchase: 3' | 237 |
| 'view: -2' | 165 |
| 'view: -1' | 151 |
| 'view: 0' | 147 |
| ': ' | 97 |
| 'purchase: 5' | 53 |
| 'add_to_cart: -2' | 26 |
| 'add_to_cart: 0' | 26 |
| 'view: ' | 25 |
| 'purchase: -2' | 20 |
| 'add_to_cart: -1' | 14 |
| 'purchase: 0' | 8 |
| 'add_to_cart: ' | 6 |
| 'purchase: -1' | 5 |

### product_id

| group | distinct ids | lines | smallest | largest |
|---|---|---|---|---|
| empty | 1 | 496 |  |  |
| seen 10 times or more | 26 | 108879 | 9001 | 9026 |
| seen under 10 times | 193 | 343 | 50016 | 59940 |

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
| 'Accra' | 22124 |
| 'Kumasi' | 11243 |
| 'Lagos' | 11151 |
| 'Takoradi' | 10959 |
| 'Ho' | 10925 |
| 'Sunyani' | 10905 |
| 'Cape Coast' | 10763 |
| 'Tema' | 10608 |
| 'Tamale' | 10554 |
| '' | 255 |
| 'Accra, Greater Accra' | 54 |
| 'Lagos, Greater Accra' | 39 |
| 'Tema, Greater Accra' | 26 |
| 'Takoradi, Greater Accra' | 26 |
| 'Ho, Greater Accra' | 20 |
| 'Kumasi, Greater Accra' | 20 |
| 'Tamale, Greater Accra' | 18 |
| 'Cape Coast, Greater Accra' | 17 |
| 'Sunyani, Greater Accra' | 11 |

### device

| value | lines |
|---|---|
| 'android' | 55017 |
| 'ios' | 18338 |
| 'mobile_web' | 18177 |
| 'desktop' | 17960 |
| '' | 226 |

### Landing time minus file-name time, in whole hours

| hours | files |
|---|---|
| 0 | 895 |
