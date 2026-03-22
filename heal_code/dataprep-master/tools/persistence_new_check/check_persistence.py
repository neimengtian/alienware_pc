import pandas as pd 
from sqlalchemy import create_engine
import arrow
import sys

ms_sheet = 'table-relation'
vital_sheet = 'vital_rec'
tab_sheet = 'table'

def create_conn(url):
    try:
        engine = create_engine(url,echo=False,pool_recycle=3600)
        conn = engine.connect()
        return conn
    except Exception as e:
        print(e)
def run_sql(url,sql):
    conn = create_conn(url)
    if conn:
        try:
            df = pd.read_sql(sql,conn)
        except Exception as e:
            df = pd.DataFrame()
            print(e)
    else:
        df = pd.DataFrame()
    if conn:
        conn.close()
    return df

def split_date(start_time, end_time, step):
    dates = []
    while start_time<=end_time:
        dates.append(start_time)
        start_time = arrow.get(start_time).shift(**step).format('YYYY-MM-DD')
    return dates
def read_tab(url, big_tabs, tab, start_time, end_time, step={'months':1}, size=10000):
    dates = split_date(start_time, end_time, step)
    df = pd.DataFrame()
    if tab in big_tabs:
        for date in dates:
            start_time = date
            end_time = arrow.get(start_time).shift(**step).format('YYYY-MM-DD')
            sql = f'SELECT * FROM {tab} WHERE DATA_DTIME>="{start_time}" AND DATA_DTIME<"{end_time}" LIMIT {size}'
            tmp = run_sql(url,sql)
            df = pd.concat([df, tmp])
    else:
        start_time = dates[0]
        ent_time = arrow.get(dates[len(dates)-1]).shift(**step).format('YYYY-MM-DD')
        
        if tab.startswith('DICT_'):
            sql = f'SELECT * FROM {tab}'
        else:
            sql = f'SELECT * FROM {tab} WHERE DATA_DTIME>="{start_time}" AND DATA_DTIME<"{end_time}"'
        df = run_sql(url, sql)
    return df

def loss_checker(df_cnf, df_data, output_fields = ['数据表名称','数据表','字段名称','字段','类型',
                                                   '【数量】','【非空数量】','【空数量】','【缺失比例】']):
    def loss(ser, data):
        field = ser['字段']
        if field in data.columns:
            total = len(data[field])
            notna = len(data[data[field].notna()])
            na = len(data[data[field].isna()])
            ser['【数量】'] = total
            ser['【非空数量】'] = notna
            ser['【空数量】'] = na
            if total > 0:
                ser['【缺失比例】'] = round(na/total,4)
            else: 
                ser['【缺失比例】'] = -1
        else:
            ser['【数量】'] = ser['【非空数量】'] = ser['【空数量】'] = ser['【缺失比例】'] = ''
        return ser
    if len(df_cnf)==0:
        df_cnf = pd.DataFrame(columns=output_fields)
        return df_cnf
    df_cnf = df_cnf.apply(lambda x : loss(x,df_data),axis=1)
    return df_cnf[output_fields]

def enum_checker(df_cnf, df_data, output_fields = ['数据表名称','数据表','字段名称','字段','类型',
                                                   '【枚举值】']):
    def enum(ser, data):
        field = ser['字段']
        if field in data.columns:
            ser['【枚举值】'] = data[field].unique().tolist()
        else:
            ser['【枚举值】'] = ''
        return ser
    if len(df_cnf)==0:
        df_cnf = pd.DataFrame(columns=output_fields)
        return df_cnf
    df_cnf = df_cnf.apply(lambda x : enum(x,df_data),axis=1)
    return df_cnf[output_fields]

def datetime_format_checker(df_cnf, df_data, output_fields = ['数据表名称','数据表','字段名称','字段','类型',
                                                   '【是否有不符合条件的记录】']):
    def isNotVail(t_str, layout):
        t_str = str(t_str)
        colon_num, blank_num, dask_num, num = (
            layout.count(':'), layout.count(' '), layout.count('-'), len(layout))

        cols_colon_num, cols_blank_num, cols_dask_num, cols_num = (
            t_str.count(':'), t_str.count(' '), t_str.count('-'), len(t_str))
        if cols_num != num:
            return True
        if cols_colon_num != colon_num:    
            return True
        if cols_blank_num != blank_num:
            return True
        if cols_dask_num != dask_num:
            return True
        return False
    def datetime_format(df_cnf, data):
        layout = df_cnf['值']
        field = df_cnf['字段']
        if len(data) == 0:
            df_cnf['【是否有不符合条件的记录】'] = 'N'
            return df_cnf

        if field in data.columns:
            data = data[data[field].notna()][field]
        else:
            df_cnf['【是否有不符合条件的记录】'] = 'N'
            return df_cnf 
        not_vail = data.apply(lambda x:isNotVail(x, layout))
        if not_vail.any():
            df_cnf['【是否有不符合条件的记录】'] = 'T'
            return df_cnf
        else:
            df_cnf['【是否有不符合条件的记录】'] = 'F'
            return df_cnf
    if len(df_cnf)==0:
        df_cnf = pd.DataFrame(columns=output_fields)
        return df_cnf
    df_cnf = df_cnf.apply(lambda x : datetime_format(x,df_data),axis=1)
    return df_cnf[output_fields]

def num_checker(cnf , data, output_fields= ['数据表名称','数据表','字段名称','字段','类型',
                                             '【最大】','【最小】','【中位数】','【均值】','【标准差】']):
    def num(tab_cnf, data):
        field = tab_cnf['字段']
        if field in data.columns:
            data[field] = pd.to_numeric(data[field],errors='coerce')
            tab_cnf['【最大】'] = data[field].max()
            tab_cnf['【最小】'] = data[field].min()
            tab_cnf['【中位数】'] = data[field].median()
            tab_cnf['【均值】'] = data[field].mean()
            tab_cnf['【标准差】'] = data[field].std()
        else:
            tab_cnf['【最大】'] = tab_cnf['【最小】'] = tab_cnf['【中位数】'] = tab_cnf['【均值】'] = tab_cnf['【标准差】'] = ''
        return tab_cnf
    if len(cnf)==0:
        cnf = pd.DataFrame(columns=output_fields)
        return cnf
    cnf = cnf.apply(lambda x:num(x,data),axis=1)
    return cnf[output_fields]

def space_checker(cnf, data, output_fields= ['数据表名称','数据表','字段名称','字段','类型',
                                             '【非空总量】','【不含有空格数量】','【含有空格数量】','【含有空格比例】']):
    def is_space(field):
        field = str(field)
        old_field_num = len(field)
        new_field = field.strip()
        new_field_num = len(new_field)
        if old_field_num != new_field_num:
            return True
        else:
            return False
    def space(tab_cnf, data):
        field = tab_cnf['字段']
        if field in data.columns:
            data = data[data[field].notna()]
            data['RESULT'] = data[field].apply(is_space)
            
            tab_cnf['【非空总量】'] = len(data)
            tab_cnf['【不含有空格数量】'] = len(data[data['RESULT']==False])
            tab_cnf['【含有空格数量】'] = len(data[data['RESULT']==True])
            if len(data)>0:
                tab_cnf['【含有空格比例】'] = round(len(data[data['RESULT']==True])/len(data) , 4)
            else:
                tab_cnf['【含有空格比例】'] = -1
        else:
            tab_cnf['【非空总量】'] = tab_cnf['【不含有空格数量】'] = tab_cnf['【含有空格数量】'] = tab_cnf['【含有空格比例】'] = ''
        return tab_cnf
    if len(cnf)==0:
        cnf = pd.DataFrame(columns=output_fields)
        return cnf
    cnf = cnf.apply(lambda x:space(x,data),axis=1)
    return cnf[output_fields]

def stru_checker(url, cnf, output_fields=['数据表名称','数据表','字段名称','字段','类型',
                                            '【数据表】','【字段】', '【类型】','【是否一致】']):
    me_sql = 'SELECT * FROM COLUMNS'
    df_meta = run_sql(url, me_sql)
    db = cnf.loc[0,'数据库']
    df_meta = df_meta[df_meta['TABLE_SCHEMA']==db]
    df_all = pd.merge(cnf,df_meta,left_on=['数据表','字段'],right_on=['TABLE_NAME','COLUMN_NAME'],how='outer')
    df_all['DATA_TYPE'] = df_all['DATA_TYPE'].apply(lambda x:str(x).upper())
    df_all.rename(columns={'TABLE_NAME':'【数据表】','COLUMN_NAME':'【字段】','DATA_TYPE':'【类型】'},inplace=True)
    df_all.loc[df_all['类型'] == df_all['【类型】'], '【是否一致】'] = 'T'
    df_all.loc[df_all['类型'] != df_all['【类型】'], '【是否一致】'] = 'F'
    return df_all[output_fields]

def ms_checker(url, cnf_file, ms_sheet, tab_sheet, start_time, end_time):
    def ms(ser, url, big_tabs, start_time, end_time, split_flag=','):
        tab_master = ser['数据表']
        tab_slave = ser['关联表']
        cols_master = ser['关联字段-数据表'].split(split_flag)
        cols_slave = ser['关联字段-关联表'].split(split_flag)
        df_master = read_tab(url, big_tabs, tab_master, start_time, end_time)
        df_slave = read_tab(url, big_tabs, tab_slave, start_time, end_time)
        df_master = df_master[cols_master]
        df_slave = df_slave[cols_slave]
        m_set = set(map(lambda x : '_'.join(x), df_master.get_values().tolist()))
        s_set = set(map(lambda x : '_'.join(x), df_slave.get_values().tolist()))
        result = m_set - s_set
        if result:
            ser['【是否存在数据表有而关联表没有的情况】'] = 'T'
        else:
            ser['【是否存在数据表有而关联表没有的情况】'] = 'F'
        return ser
    df_ms = pd.read_excel(cnf_file,sheet_name=ms_sheet)
    tab_cnf = pd.read_excel(cnf_file,sheet_name=tab_sheet)
    tab_cnf = tab_cnf[['数据表','是否大表']]
    df_ms = pd.merge(df_ms,tab_cnf,left_on=['数据表'], right_on=['数据表'], how='left')
    df_ms.rename(columns={'是否大表':'master_is_big'},inplace=True)
    df_ms = pd.merge(df_ms,tab_cnf,left_on=['关联表'], right_on=['数据表'], how='left')
    df_ms.rename(columns={'是否大表':'slave_is_big','数据表_x':'数据表'},inplace=True)
    df_ms = df_ms[df_ms['关联表'].notna()]
    big_tabs = set(df_ms[df_ms['master_is_big']=='T']['数据表'].tolist() + df_ms[df_ms['slave_is_big']=='T']['关联表'].tolist())
    df_ms = df_ms.apply(lambda x : ms(x, url, big_tabs, start_time, end_time),axis=1)
    return df_ms

def repeat_checker(cnf, data, output_fields=['数据库','数据表名称','数据表','业务主键',
                                      '【总量】','【重复数量】','【重复比例】']):
    def repeat(tab_cnf, data):
        key_lst = tab_cnf['业务主键'].split(',')
        for i in range(0,len(key_lst)):
            if key_lst[i] in data.columns.tolist():
                if 'KEY' not in data.columns.tolist():
                    data['KEY'] = data[key_lst[i]]
                else:
                    data['KEY'] = data['KEY'] + '_' + data[key_lst[i]]
        tab_cnf['【总量】'] = len(data)
        tab_cnf['【重复数量】'] = len(data[data['KEY'].duplicated()])
        if len(data)>0:  
            tab_cnf['【重复比例】'] = round(len(data[data['KEY'].duplicated()])/len(data),4)
        else:
            tab_cnf['【重复比例】'] = -1
        return tab_cnf
    if len(cnf)==0:
        cnf = pd.DataFrame(columns=output_fields)
        return cnf
    cnf = cnf.apply(lambda x : repeat(x, data), axis=1)
    return cnf[output_fields]

def vital_checker(cnf_file, sheet_name, data, output_fields=['检查项','【最大】','【最小】','【中位数】','【均值】','【标准差】']):
    def vital_num(col_cnf, data):
        col = col_cnf['检查项']
        data = data[data['VITAL_TYPE']==col]
        col_cnf['【最大】'] = data['VITAL_VALUE'].max()
        col_cnf['【最小】'] = data['VITAL_VALUE'].min()
        col_cnf['【中位数】'] = data['VITAL_VALUE'].median()
        col_cnf['【均值】'] = data['VITAL_VALUE'].mean()
        col_cnf['【标准差】'] = data['VITAL_VALUE'].std()
        return col_cnf
    cnf = pd.read_excel(cnf_file,sheet_name=sheet_name)
    cnf =  cnf[cnf['数字型'] == 'T']
    vital_keys = cnf['检查项'].tolist()
    data = data[data['VITAL_TYPE'].isin(vital_keys)]
    data['VITAL_VALUE'] = pd.to_numeric(data['VITAL_VALUE'],errors='coerce')
    cnf = cnf.apply(lambda x:vital_num(x, data),axis=1)
    return cnf[output_fields]

def flow(cnf_file, out_file, ms_sheet, tab_sheet, vital_sheet, start_time, end_time):
    '''
      params:
        url: target data url
        meta_url: url of the tables and colums information
        cnf_file: config file name(excel)
        ms_sheet: config of the subordinative compound
        vital_sheet: config of the vital_sign
    '''
    # config
    df_table = pd.read_excel(cnf_file,sheet_name=tab_sheet)
    df_field = pd.read_excel(cnf_file,sheet_name='field')
    df_cof = pd.read_excel(cnf_file,sheet_name='common')
    field_cnf = pd.merge(df_field, df_table, on=['数据表'], how='inner' )
    field_cnf = pd.merge(field_cnf, df_cof, left_on=['时间类型'], right_on=['项名'],how='left')
    loss_cnf = field_cnf[field_cnf['核心字段']=='T']
    enum_cnf = field_cnf[field_cnf['枚举类型']=='T']
    format_cnf = field_cnf[field_cnf['时间类型'].notna()] 
    num_cnf = field_cnf[field_cnf['数值型']=='T']
    repeat_cnf = df_table[df_table['业务主键'].notna()] 
    # get database name
    db = df_table.loc[0,'数据库']
    ip = df_cof[df_cof['项名']=='ip'].reset_index().loc[0,'值']
    port = df_cof[df_cof['项名']=='port'].reset_index().loc[0,'值']
    # url 
    url = f'mysql+mysqldb://root:bigdata@{ip}:{port}/{db}?charset=utf8'
    meta_url = f'mysql+mysqldb://root:bigdata@{ip}:{port}/information_schema?charset=utf8'
    # get tables name
    big_tabs = set(field_cnf[field_cnf['是否大表']=='T']['数据表'].tolist())
    tabs = set(field_cnf['数据表'])
    # stroe result
    df_loss = pd.DataFrame()
    df_enum = pd.DataFrame()
    df_format = pd.DataFrame()
    df_num = pd.DataFrame()
    df_space = pd.DataFrame()
    df_repeat = pd.DataFrame()
    df_stru = stru_checker(meta_url, field_cnf)
    df_ms = ms_checker(url, cnf_file, ms_sheet, tab_sheet, start_time, end_time)
    df_vital = pd.DataFrame()
    # checker
    for tab in tabs:
        print(tab)
        df = read_tab(url, big_tabs, tab, start_time, end_time)
        if tab == 'GLB_VITAL_SIGNS':
            df_vital = vital_checker(cnf_file, vital_sheet, df)
        loss_tab = loss_cnf[loss_cnf['数据表']==tab]
        enum_tab = enum_cnf[enum_cnf['数据表']==tab]
        format_tab = format_cnf[format_cnf['数据表']==tab]
        num_tab = num_cnf[num_cnf['数据表']==tab]
        tmp_repeat = repeat_cnf[repeat_cnf['数据表']==tab]

        tmp_loss = loss_checker(loss_tab, df)
        tmp_enum = enum_checker(enum_tab, df)
        tmp_format = datetime_format_checker(format_tab,df)
        tmp_num = num_checker(num_tab, df)
        tmp_space = space_checker(loss_tab, df)
        tmp_repeat = repeat_checker(tmp_repeat, df)


        df_loss = pd.concat([df_loss, tmp_loss])
        df_enum = pd.concat([df_enum, tmp_enum])
        df_format = pd.concat([df_format, tmp_format])
        df_num = pd.concat([df_num, tmp_num])
        df_space = pd.concat([df_space, tmp_space])
        df_repeat = pd.concat([df_repeat, tmp_repeat])

    #szve excel
    write = pd.ExcelWriter(out_file)
    df_stru.to_excel(write, sheet_name='table-structure', index=False)
    df_loss.to_excel(write, sheet_name='field-loss', index=False)
    df_space.to_excel(write, sheet_name='field-special-charactor', index=False)
    df_enum.to_excel(write, sheet_name='field-enum', index=False)
    df_num.to_excel(write, sheet_name='field-num', index=False)
    df_format.to_excel(write, sheet_name='field-time', index=False)
    df_vital.to_excel(write, sheet_name='vital-rec', index=False)
    df_ms.to_excel(write, sheet_name='table-relation', index=False)
    df_repeat.to_excel(write, sheet_name='table-repeat', index=False)
    write.save()
    
if __name__ == '__main__':
    cnf_file = sys.argv[1] + '.xlsx'
    out_file = sys.argv[2] + '.xlsx'
    start_time = sys.argv[3]
    end_time = sys.argv[4]
    flow(cnf_file, out_file, ms_sheet,tab_sheet, vital_sheet, start_time, end_time)
    print('successful')
