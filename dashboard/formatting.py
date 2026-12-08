"""Vietnamese display copies; source IDs, Decimal money and exports stay exact."""
from decimal import Decimal,localcontext
import pandas as pd

def number(value,digits=0):
    value=Decimal(str(value))
    if not value.is_finite():return '—'
    with localcontext() as context:
        context.prec=50
        return format(value,',.'+str(digits)+'f').translate(str.maketrans({',':'.','.':','}))

def percent(value,digits=2):return number(Decimal(str(value))*100,digits)+'%'

def compact_money(value):
    value=Decimal(str(value))
    if abs(value)>=1000000:return number(value/Decimal(1000000),2)+' triệu'
    if abs(value)>=1000:return number(value/Decimal(1000),2)+' nghìn'
    return number(value,2)

def numeric_summary(frame):
    result=frame.copy()
    for column in result.columns:
        if column not in ['feature','unit']:result[column]=pd.to_numeric(result[column],errors='raise')
    return result
