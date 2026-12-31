

{{

    monthly_summary(
        model_name= ref('mrt_monthly_sales'),
        group_cols = ["order_month", "product_fruit"],
        sum_cols = ["items_sold", "order_revenue"],
    )

}}
