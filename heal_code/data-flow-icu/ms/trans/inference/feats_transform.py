import re

import pandas as pd
from vectorsplit import FEATURES_DF

from loguru import logger


def feas_contribs_trans(fea_contribs, fea_values):
    """
    将特征转换成有物理意义的字段，
    """
    feas_contb_dict, fea_val_dict = trans(fea_contribs, fea_values)
    contb_sort = sorted(feas_contb_dict.items(), key=lambda asd: asd[1],
                        reverse=True)
    contbs_transform = []
    count = 0
    for contb in contb_sort:
        if count < 5:
            key = contb[0]
            value = fea_val_dict[key]
            if key == 'PBV':
                value = '全身血容量' + str(value)
            elif key == 'BE_ESLD':
                value = 'ESLD评分' + str(value)
            elif key == 'BE_MELD':
                value = 'MELD评分' + str(value)
            if value == fea_values[key]:
                value = key + str(value)
            contbs_transform.append(value)
            count = count + 1
        else:
            break
    return contbs_transform


def feas_contribs_trans_test(fea_contribs, fea_values):
    """
    将特征转换成有物理意义的字段，
    """
    feas_contb_dict, fea_val_dict = trans(fea_contribs, fea_values)
    contb_sort = dict(sorted(feas_contb_dict.items(), key=lambda asd: asd[1],
                      reverse=True))
    contbs_transform = {}
    contbs_columns = {}
    # 对贡献度变量进行转换，如果有没有转换的则用该特征的原始名称+对应的值
    for key, val in contb_sort.items():
        value = fea_val_dict[key]
        if key == 'PBV':
            value = '全身血容量' + str('%.2f' %value)
        elif key == 'BE_ESLD':
            value = 'ESLD评分' + str('%.2f' %value)
        elif key == 'BE_MELD':
            value = 'MELD评分' + str('%.2f' %value)
        if value == fea_values[key]:
            value = key + '' + str('%.2f' %value)
        # 如果top5中有特征值缺失，则不纳入top5中，继续找下一个不为空的作为top5中的一项
        value = value.replace('-999', '缺失')
        if value.find('缺失')>-1:
            continue
        if len(list(contbs_transform.keys()))==5:
            break
        contbs_transform[value] = round(val, 3)
        contbs_columns[key] = fea_values[key]
    logger.debug('contbs_transform:', contbs_transform)
    logger.debug('-------------------------')
    logger.debug('contbs_key:', contbs_columns)
    return contbs_transform, contbs_columns


def trans(fea_contribs, fea_values):
    feas_contb_dict, fea_val_dict = {}, {}
    # 对local变量进行转换
    feas_contb_dict, fea_val_dict = local_transform(fea_contribs, fea_values)
    # 对label变量进行转换
    feas_contb_dict, fea_val_dict = labels_transform(feas_contb_dict, fea_val_dict)
    # 对诊断名称进行转换
    feas_contb_dict, fea_val_dict = diag_transform(feas_contb_dict, fea_val_dict)
    # onehot转换
    feas_contb_dict, fea_val_dict = onehot_transform(feas_contb_dict, fea_val_dict)
    # 对手术名称op进行转换
    feas_contb_dict, fea_val_dict = op_transform(feas_contb_dict, fea_val_dict)
    # 手术操作转换
    feas_contb_dict, fea_val_dict = optp_transform(feas_contb_dict, fea_val_dict)
    # 医师信息转换
    feas_contb_dict, fea_val_dict = doct_transform(feas_contb_dict, fea_val_dict, fea_values['OP_DOCT_NAME'])
    # 科室信息转换
    feas_contb_dict, fea_val_dict = dept_transform(feas_contb_dict, fea_val_dict, fea_values['DEPT_NAME'])
    # 手术数量相关信息转换
    feas_contb_dict, fea_val_dict = op_len_num_transfrom(feas_contb_dict, fea_val_dict)
    return feas_contb_dict, fea_val_dict


# 输入变量转换
def local_transform(fea_contribs, fea_values):
    """
    从vectorsplit中的csv文件中获取已有中文意义名称，并进行转换
    trans_contib:转化完成的特征贡献度
    trans_fea_v：转化完成的特征原始value
    no_trans"mei:没有转化完成的特征贡献度
    """
    keys = FEATURES_DF.NAME.tolist()
    values = FEATURES_DF.REMARK.tolist()
    feas = dict(zip(keys, values))
    trans_contib = {}
    trans_fea_v = {}
    for key in fea_contribs.keys():
        k = key
        if key in feas.keys():
            if fea_values[key] == -999:
                value = f'{feas[key]}值缺失'
            else:
                value = f"{feas[key]}值{('%.2f' %fea_values[key])}"
        else:
            value = fea_values[key]
        trans_contib[k] = fea_contribs[key]
        trans_fea_v[k] = value
    return trans_contib, trans_fea_v


# 诊断变换
def diag_transform(fea_contribs, fea_values):
    """
    疾病名称诊断转换
    """
    ptrn = re.compile('^diag_*')
    feas = [x for x in fea_contribs.keys() if ptrn.match(x)]    
    trans_contib = {}
    trans_fea_v = {}
    for diag in fea_contribs:
        k = diag
        if diag in feas:
            tmp = diag.split('_')[1]
            if fea_values[diag] == 1:
                value = f"诊断含有{tmp}"
            else:
                value = f"诊断不含有{tmp}"
        else:
            value = fea_values[diag]
        trans_contib[k] = fea_contribs[diag]
        trans_fea_v[k] = value
    return trans_contib, trans_fea_v


# 高维变量转换
def labels_transform(fea_contribs, fea_values):
    """
    高维变量的转换
    """
    label_feas = ['opname_loc_label', 'opname_opt_label', 'opname_path_label']
    trans_contib = {}
    trans_fea_v = {}
    for key in fea_contribs.keys():
        k = key
        v_f = fea_values[key]
        if key in label_feas:
            if key in 'opname_loc_label':
                v_f = '手术部位'
            elif key in 'opname_opt_label':
                v_f = '手术操作'
            elif key in 'opname_path_label':
                v_f = '手术入路'
            else:
                pass  
        else:
            pass
        trans_contib[k] = fea_contribs[key]
        trans_fea_v[k] = v_f
    return trans_contib, trans_fea_v


#onehot
def onehot_transform(fea_contribs, fea_values):
    """
    对onehot进行转换
    """
    # import pdb
    # pdb.set_trace()
    sex_code = re.compile('^SEX_CODE')
    bld_group_code = re.compile('^BLD_GROUP_CODE')
    inci_level_code = re.compile('^INCI_LEVEL_CODE')
    op_level = re.compile('^OP_LEVEL')
    trans_contib = {}
    trans_fea_v = {}
    for key in fea_contribs:
        k = key
        if sex_code.match(key):
            tmp = key.split('SEX_CODE_')
            value = f'性别{tmp[1]}'.replace('-999', '未知').replace('0', '未知')
        elif bld_group_code.match(key):
            tmp = key.split('BLD_GROUP_CODE')
            value = f'血型{tmp[1]}'.replace('-999', '未知').replace('5', '未知')
        elif inci_level_code.match(key):
            tmp = key.split('INCI_LEVEL_CODE')
            value = f'切口分类{tmp[1]}'.replace('-999', '未知').replace('5', '未知')
        elif op_level.match(key):
            tmp = key.split('OP_LEVEL')
            value = f'手术等级{tmp[1]}'.replace('-999', '未知')
        else:
            value = fea_values[key]
        trans_contib[k] = fea_contribs[key]
        trans_fea_v[k] = value
    return trans_contib, trans_fea_v


# op
def op_transform(fea_contribs, fea_values):
    ptrn = re.compile('^op_')
    feas = [x for x in fea_contribs.keys() if ptrn.match(x)]
    trans_contib = {}
    trans_fea_v = {}
    
    for key in fea_contribs:
        k = key
        if key in feas:
            tmp = key.split('_')[1]
            if fea_values[key]==1:
                value = f'手术含有{tmp}'
            else:
                value = f'手术不含有{tmp}'
        else:
            value = fea_values[key]
        trans_contib[k] = fea_contribs[key]
        trans_fea_v[k] = value
    return trans_contib, trans_fea_v


# optp
def optp_transform(fea_contribs, fea_values):
    ptrn = re.compile('^optp_')
    feas = [x for x in fea_contribs.keys() if ptrn.match(x)]
    trans_contib = {}
    trans_fea_v = {}   
    for key in fea_contribs:
        k = key
        if key in feas:
            tmp = key.split('_')[1]
            if fea_values[key] == 1:
                value = f'{tmp}手术'
            else:
                value = f'非{tmp}手术'
        else:
            value = fea_values[key]
        trans_contib[k] = fea_contribs[key]
        trans_fea_v[k] = value
    return trans_contib, trans_fea_v


# OP_DOCT_NAME
def doct_transform(fea_contribs, fea_values, op_doct_name):
    ptrn = re.compile('^OP_DOCT_NAME_')
    feas = [x for x in fea_contribs.keys() if ptrn.match(x)]
    trans_contib = {}
    trans_fea_v = {}
    for key in fea_contribs:
        if key not in feas:
            trans_contib[key] = fea_contribs[key]
            trans_fea_v[key] = fea_values[key]
    count = 0
    for key in fea_contribs:
        if key in feas:
            if count==0:
                trans_contib['OP_DOCT_NAME'] = fea_contribs[key]
            else:
                trans_contib['OP_DOCT_NAME'] += fea_contribs[key]
            count = count + 1
            trans_fea_v['OP_DOCT_NAME'] = f"医师信息{op_doct_name}"
    return trans_contib, trans_fea_v  

# DEPT_NAME
def dept_transform(fea_contribs, fea_values, dept_name):
    ptrn = re.compile('^DEPT_NAME_')
    feas = [x for x in fea_contribs.keys() if ptrn.match(x)]
    trans_contib = {}
    trans_fea_v = {}
    for key in fea_contribs:
        if key not in feas:
            trans_contib[key] = fea_contribs[key]
            trans_fea_v[key] = fea_values[key]

    count = 0
    for key in fea_contribs:
        if key in feas:
            if count==0:
                trans_contib['DEPT_NAME'] = fea_contribs[key]
            else:
                trans_contib['DEPT_NAME'] += fea_contribs[key]
            count = count + 1
            trans_fea_v['DEPT_NAME'] = f"科室信息{dept_name}"
    return trans_contib, trans_fea_v 


# 手术长度    
def op_len_num_transfrom(fea_contribs, fea_values):
    c_surgnew_len = 'c_surgnew_len'
    c_op_num = 'c_op_num'
    loc_num = 'loc_num'
    opt_num = 'opt_num'
    trans_contib = {}
    trans_fea_v = {}  
    for key in fea_contribs:
        k = key
        v = fea_values[key]
        if key in c_surgnew_len:
            value = f'手术复杂度{v}'
        elif key in c_op_num:
            value = f'手术个数:{v}'
        elif key in loc_num:
            value = f'手术部位个数:{v}'
        elif key in opt_num:
            value = f'手术操作个数:{v}'
        else:
            value = v
        trans_contib[k] = fea_contribs[key]
        trans_fea_v[k] = value
    return trans_contib, trans_fea_v


if __name__ == "__main__":
    #test 
    dict_key = ['BE_LAB_HB', 'diag_感染', 'opname_loc_label', 'op_髋关节', 'optp_置换术',
                'SEX_CODE_0', 'loc_num', 'DEPT_NAME_骨科', 'DEPT_NAME','OP_DOCT_NAME','OP_DOCT_NAME_rbc_loss', 'OP_DOCT_NAME_rbc', 'c_surgnew_len', 'PBV', 'BE_MELD']
    i = 10
    dict_ = {}
    for key in dict_key:
        dict_[key] = i
        i = i-1
    fea_con = pd.Series(dict_)
    fea_val = pd.Series({key: 1.0 for key in dict_key})
    logger.info(feas_contribs_trans_test(fea_con, fea_val))   
