from datetime import datetime

import pydantic


class CustomerResearchModel(pydantic.BaseModel):
    date_id: datetime
    category_id: int
    geo_id: int
    sales_qty: int
    sales_amt: int
