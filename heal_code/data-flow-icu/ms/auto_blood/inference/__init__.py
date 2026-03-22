import os
import re
from sklearn.externals.joblib import load
import pandas as pd
from loguru import logger 
from trans.inference import load_pipe
from trans.inference.models import trans_predict
INFERENCE_DIR = os.path.dirname(__file__)

#['INHOS_DIAG_NAME','LAB_HB', 'AGE', 'SEX_NAME', 'WEIGHT','LAB_HCT','LAB_PT','LAB_APTT','LAB_PLT']
MUSTBE_VARS_MAPPING = {'AGE':{'table':'基本信息表', 'disig':'年龄'},
                       'SEX_CODE':{'table':'基本信息表', 'disig':'性别代码'},
                       'INHOS_DIAG_NAME':{'table':'入院记录', 'disig':'诊断'},
                       'BE_LAB_HB':{'table':'实验室检查血常规', 'disig':'血红蛋白'},
                       'BE_LAB_HCT':{'table':'实验室检查血常规', 'disig':'红细胞压积'},
                       'BE_LAB_PT':{'table':'实验室检查凝血', 'disig':'凝血酶原时间'},
                       'BE_LAB_APTT':{'table':'实验室检查凝血', 'disig':'活化部分凝血酶原时间'},
                       'BE_LAB_PLT':{'table':'实验室检查血常规', 'disig':'血小板'},
                       'BE_LAB_WBC':{'table':'实验室检查血常规', 'disig':'白细胞计数'},
}
def load_model(model_dir):
    'load predictive model'
    return load(model_dir)
#新添字段0表示参数缺失；1表示不适用；2表示适用
def base_assess(df):
    df = df.reset_index(drop=True)
    df['INDEX'] = df.index
    #AGE:16~70
    age_index=(df['AGE']>70)|(df['AGE']<16)
    df_age_not = df[age_index]  #年龄不满足要求的患者
    df_age_not = df_age_not.assign(BASE_ASSESS=1)
    df_age = df[~age_index]   #满足年龄条件的患者
    
    #weight:woman>=45; man>=50
    weight_index=((df_age['SEX_CODE']==2) & (df_age['WEIGHT']<45)) | ((df_age['SEX_CODE']==1) & (df_age['WEIGHT']<50))
    df_weight_not = df_age[weight_index]
    df_weight_not = df_weight_not.assign(BASE_ASSESS=1)
    df_weight = df_age[~weight_index]
    
    #HB:man>=120;woman>=110;pregnant>=100
    hb_index=((df_weight['LAB_HB']<120) & (df_weight['SEX_CODE']==1)) | ((df_weight['LAB_HB']<100) & (df_weight['SEX_CODE']==2)) | ((df_weight['SEX_CODE']==2) & (df_weight['LAB_HB']<110) & (df_weight['PREGNANT']==0))
    df_hb_not = df_weight[hb_index]
    df_hb_not = df_hb_not.assign(BASE_ASSESS=1)
    df_hb = df_weight[~hb_index]
    
    #红细胞压积HCT:>=33
    hct_index=(df_hb['LAB_HCT']<33)
    df_hct_not = df_hb[hct_index]
    df_hct_not = df_hct_not.assign(BASE_ASSESS=1)
    df_hct = df_hb[~hct_index]
    #pt<18.2
    pt_index=(df_hct['LAB_PT']>=18.2)
    df_pt_not = df_hct[pt_index]
    df_pt_not = df_pt_not.assign(BASE_ASSESS=1)
    df_pt = df_hct[~pt_index]
    #aptt<44.98
    aptt_index=(df_pt['LAB_APTT']>=44.98)
    df_aptt_not = df_pt[aptt_index]
    df_aptt_not = df_aptt_not.assign(BASE_ASSESS=1)
    df_aptt = df_pt[~aptt_index]
    #plt>=10
    plt_index=(df_aptt['LAB_PLT']<100)
    df_plt_not = df_aptt[plt_index]
    df_plt_not = df_plt_not.assign(BASE_ASSESS=1)
    df_plt = df_aptt[~plt_index]
    
    df_plt = df_plt.assign(BASE_ASSESS=2)   #满足结构化指标评估的数据
    df_final = pd.concat([df_age_not,df_weight_not,df_hb_not,df_hct_not,df_pt_not,df_aptt_not,df_plt_not,df_plt])
    df_final = df_final.sort_values("INDEX",ascending=True).drop(['INDEX'], axis=1)
    return df_final
'''
禁忌症诊断
'''
def contraindication_assess(df):
    def detect_contraindication(x,cols,disease_name,result):
        for col in cols:
            if disease_name in x[col]:
                result.append(disease_name)
                break
        return result
    #脓毒症
    def sepsis_judgment(x):
        sepsis = []
        if x['TEMPERATURE']>37.2:
            sepsis.append(f"体温过高:{x['TEMPERATURE']}")
        for symptom in ['脓毒症','感染','发热']:
            sepsis = detect_contraindication(x,['INHOS_DIAG_NAME'],symptom,sepsis)
        if (x['LAB_WBC']<4) or (x['LAB_WBC']>10):
            sepsis.append(f"白细胞不满足要求: {x['LAB_WBC']}")
        if len(sepsis) == 0:
            sepsis.append('无')
        return sepsis
    df['sepsis'] = df.apply(sepsis_judgment,axis=1)

    #肝肾功能不全
    def kidney_judgment(x):
        kidney = []
        for symptom in ['慢性肾功能不全','急性肾功能不全','尿毒症期','急性肝功能衰竭']:
            kidney = detect_contraindication(x,['INHOS_DIAG_NAME','PAS_HD','PRE_HD'],symptom,kidney)
        if len(kidney) == 0:
            kidney.append('无')
        return kidney
    df['kidney'] = df.apply(kidney_judgment,axis=1)

    #心脏疾病
    def heart_judgment(x):
        heart = []
        for symptom in ['心功能III级','心功能IV级','心率失常']:
            heart = detect_contraindication(x,['INHOS_DIAG_NAME'],symptom,heart)
        if len(heart) == 0:
            heart.append('无')
        return heart
    df['heart'] = df.apply(heart_judgment,axis=1)

    #血压偏低
    def bp_judgment(x):
        bp = []
        if x['SYSTOLIC_PRESSURE']<90:
            bp.append(f"血压偏低:{x['SYSTOLIC_PRESSURE']}")
        if len(bp) == 0:
            bp.append('无')
        return bp
    df['bp'] = df.apply(bp_judgment,axis=1)

    #癫痫
    def epilepsy_judgment(x):
        epilepsy = []
        epilepsy = detect_contraindication(x,['INHOS_DIAG_NAME','PAS_HD','PRE_HD'],'癫痫',epilepsy)
        if len(epilepsy) == 0:
            epilepsy.append('无')
        return epilepsy
    df['epilepsy'] = df.apply(epilepsy_judgment,axis=1)

    #凝血
    def congulation_judgment(x):
        congulation = []
        if x['LAB_PT'] >= 18.2:
            congulation.append(f"凝血酶原时间PT偏大:{x['LAB_PT']}")
        if x['LAB_APTT'] >= 44.98:
            congulation.append(f"活化部分凝血活酶时间APTT偏大:{x['LAB_APTT']}")
        if len(congulation) == 0:
            congulation.append('无')
        return congulation
    df['congulation'] = df.apply(congulation_judgment,axis=1)
    
    def contra(x):
        if x['sepsis']==['无'] and x['kidney']==['无'] and x['heart']==['无'] and x['bp']==['无'] and \
            x['epilepsy']==['无'] and x['congulation']==['无']:
            return 2
        else:
            return 1
    df['CONTRAINDICATION'] = df.apply(contra,axis=1)
    return df

def blood_loss(pipe, data):
    #此处需要调失血量模型接口
    loss_result, _, _, _ = trans_predict(pipe=pipe, input_df=data.fillna(-999))
    return loss_result['loss']
    
def assess(x):
    #BASE_ASSESS和CONTRAINDICATION取值只能是1或2
    if x['BASE_ASSESS']==1 or x['CONTRAINDICATION']==1:   
        return "不适合采集"
    else:
        if x['BLOOD_LOSS']<400:
            return "谨慎推荐"
        elif x['BLOOD_LOSS']>1000 and x['LAB_HB']>=130:
            return "推荐单采"
        else:
            return "推荐全血"

from auto_blood.inference.models import auto_blood_func