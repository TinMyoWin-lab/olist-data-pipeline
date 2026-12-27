# Payments and review scores

These results use the full Olist snapshot. Run each linked query after loading the warehouse. Payment totals are in Brazilian reais. Review scores range from 1 to 5.

## Which payment type accounts for the most money?

[Run the SQL](../sql/analysis/payment_types.sql)

Credit cards account for BRL 12,542,084.19 of BRL 16,008,872.12. A split payment contributes one row per payment sequence.

| payment_type | payments | total_brl |
| --- | ---: | ---: |
| credit_card | 76795 | 12542084.19 |
| boleto | 19784 | 2869361.27 |
| voucher | 5775 | 379436.87 |
| debit_card | 1529 | 217989.79 |
| not_defined | 3 | 0.00 |

## How did the average review score change by month?

[Run the SQL](../sql/analysis/monthly_reviews.sql)

The average rose from 3.73 in March 2018 to 4.29 in July 2018. Each review counts once in its creation month. Months without reviews are omitted.

| review_month | reviews | avg_score |
| --- | ---: | ---: |
| 2016-10 | 179 | 4.06 |
| 2016-11 | 101 | 3.19 |
| 2016-12 | 45 | 2.36 |
| 2017-01 | 239 | 4.34 |
| 2017-02 | 1413 | 4.28 |
| 2017-03 | 2481 | 4.03 |
| 2017-04 | 2055 | 4.04 |
| 2017-05 | 3710 | 4.10 |
| 2017-06 | 3440 | 4.13 |
| 2017-07 | 3503 | 4.18 |
| 2017-08 | 4503 | 4.22 |
| 2017-09 | 4199 | 4.18 |
| 2017-10 | 4424 | 4.18 |
| 2017-11 | 4786 | 4.11 |
| 2017-12 | 7982 | 3.93 |
| 2018-01 | 6179 | 4.06 |
| 2018-02 | 6101 | 4.01 |
| 2018-03 | 7803 | 3.73 |
| 2018-04 | 7287 | 3.92 |
| 2018-05 | 7458 | 4.19 |
| 2018-06 | 6715 | 4.20 |
| 2018-07 | 5634 | 4.29 |
| 2018-08 | 8987 | 4.21 |

## Which five customer states had the lowest average scores?

[Run the SQL](../sql/analysis/lowest_rated_states.sql)

Roraima (RR) had the lowest mean, 3.61, from just 46 reviews. Compare sample sizes before prioritizing a state. The ranking uses unrounded averages.

| state | reviews | avg_score |
| --- | ---: | ---: |
| RR | 46 | 3.61 |
| AL | 414 | 3.75 |
| MA | 746 | 3.76 |
| SE | 349 | 3.81 |
| PA | 968 | 3.85 |
