import os
import math
from urllib.parse import quote
import numpy as np
import json
from collections import Counter
import unicodedata
import sqlite3 as db
from loguru import logger
from heapq import nlargest
from trans.ICDEncode.SearchCode.utils import apis


def readJson(x):
    ret = apis.getJsonData(x)
    return ret


def dictMatchFlag(strValue, dictValue):
    '''find strValue from dictValue's key
    '''
    RO = lambda x: x.replace('(', '').replace(')', '')
    for key in dictValue:
        if strValue == key or RO(strValue) == RO(key):
            return True, key
    return False, None

def matchDataBM25(target, searchType, codeList, n, weightList, matchBody, methodChosen=apis.supportMethod):
    if target == '':
        return []
    # parameters
    k1 = 1
    k2 = 1
    b = 0.5
    cutDict = apis.mySegFunc(target, method=methodChosen)
    if searchType == 'ope':
        IDFDict = {method: {word:
                                np.log(len(codeList) / (opeCodeIDFDict[method].get(word, 0) + 1))
                            for word in cutDict[method]} for method in cutDict}
    else:
        IDFDict = {method: {word:
                                np.log(len(codeList) / (disCodeIDFDict[method].get(word, 0) + 1))
                            for word in cutDict[method]} for method in cutDict}
    codeListWithScoreList = []
    targetFD = {method:Counter(list(cutDict[method].keys())) for method in cutDict}
    for codeRecord in codeList:        
        code = codeRecord[0]
        name = codeRecord[1]
        ICDCutDict = json.loads(codeRecord[2])
        scoreList = [code, name]
        for method in methodChosen:
            score = 0
            recordFD = Counter(list(ICDCutDict[method].keys()))
            for word in cutDict[method]:
                f_i = recordFD.get(word, 0)
                qf_i = targetFD[method][word]
                dl = sum([ICDCutDict[method][word]['TF']*len(ICDCutDict[method]) for word in ICDCutDict[method]])
                avgdl = opeLength[method] if searchType == 'ope' else disLength[method]

                K = k1 * (1 - b + b * dl / avgdl)
                R = (f_i * (k1 + 1) / (f_i + K)) * (qf_i*(k2 + 1) / (qf_i + k2))

                theta = 1
                if matchBody == '1':
                    if word in bodyDataDict['Raw']:
                        theta = 3

                score = score + IDFDict[method][word] * theta * R
            scoreList.append(float('%.1f' % score))

        if len(methodChosen) == len(apis.supportMethod):
            scoreList.append(
                float('%.1f' % (
                        scoreList[2] * weightList[0] + scoreList[3] * weightList[1] +
                        scoreList[4] * weightList[2] + scoreList[5] * weightList[3]
                ))
            )
        codeListWithScoreList.append(scoreList)

    if len(methodChosen) == len(apis.supportMethod):
        return nlargest(n, codeListWithScoreList, key=lambda x: x[-1])
    else:
        return nlargest(n, codeListWithScoreList, key=lambda x: x[2])

def matchDataTFIDF(target, searchType, codeList, n, weightList, matchBody, param, methodChosen=apis.supportMethod):
    opeCodeIDFDict = param['opeIDF']
    disCodeIDFDict = param['disIDF']
    bodyDataDict = param['body']
    opeLength = param['opeLen']
    disLength = param['disLen']   
    
    if target == '':
        return []
    
    
    #对目标短语用不同方法进行分词
    cutDict = apis.mySegFunc(target, method=methodChosen)
    
    # compute TF-IDF for each method each word
    TF_IDF = {method:{} for method in cutDict}
    TF_Frequency = {method:{} for method in cutDict}
    d1 = {}
    
    for method in cutDict:        
        #compute the TF for current sample's op name
        #w特征在第n个样本内的归一化TF值为：
        #TF(n, w) = w在样本n中出现的次数 / 样本n中的词的总数        
        for word in cutDict[method]:
            if word not in TF_Frequency[method]:
                TF_Frequency[method][word] = 0
            TF_Frequency[method][word] += 1
            
        for word in TF_Frequency[method]:
            if word not in TF_IDF[method]:
                TF_IDF[method][word] = {}
            TF_IDF[method][word]['TF'] = TF_Frequency[method][word] / len(cutDict[method])
        
        #for word in TF_Frequency[method]:
        #    logger.debug(method, word, 'TF=%4.2f'%(TF_IDF[method][word]['TF']))
 
        #计算当前样本手术名称的TF-IDF，对人体部位的关键词增加匹配的权重
        for word in set(cutDict[method].keys()):            
            #计算权重
            theta = 1
            if matchBody == '1':
                if word in bodyDataDict['Raw']:
                    theta = 3
            #计算逆文档频率：当前词在ICD定义的所有手术名称中的“常见”程度
            #IDF(w)=log(所有文档的总数 / (包含w关键词的文档总数 + 1))
            if searchType == 0:
                TF_IDF[method][word]['IDF'] = np.log(len(codeList) / (1 + opeCodeIDFDict[method].get(word, 0))) * theta
            else:
                TF_IDF[method][word]['IDF'] = np.log(len(codeList) / (1 + disCodeIDFDict[method].get(word, 0))) * theta
            
            TF_IDF[method][word]['TFIDF'] = TF_IDF[method][word]['TF'] * TF_IDF[method][word]['IDF']


        for word in set(cutDict[method].keys()):
            logger.debug(method, word, 'TFIDF=%4.2f'%(TF_IDF[method][word]['TFIDF']))

        #计算当前样本所有关键词的TF-IDF的平方和均方
        d1[method] = sum([TF_IDF[method][key]['TFIDF']**2 for key in TF_IDF[method]])**0.5
        if sum([TF_IDF[method][key]['TFIDF']**2 for key in TF_IDF[method]])**0.5 == 0:
            logger.debug('error')
    
    
    codeListWithScoreDict = {}
    for codeRecord in codeList:
        code = codeRecord[0]
        name = codeRecord[1]
        ICDCutDict = json.loads(codeRecord[2])
        for method in methodChosen:
            # compute current matching score
            d2 = sum([float(ICDCutDict[method][key]['TFIDF'])**2 for key in ICDCutDict[method]])**0.5
            denominator = d1[method] * d2
            numerator = 0
            for word in cutDict[method]:
                #待匹配的手术名称里的关键词是否出现在ICD编码词典中
                checkMatch = dictMatchFlag(word, ICDCutDict[method])
                if checkMatch[0]:
                    numerator = numerator + ICDCutDict[method][checkMatch[1]]['TFIDF'] * \
                                            TF_IDF[method][word]['TFIDF']
            matchScore = numerator / denominator

            #1 : take the max
            if code not in codeListWithScoreDict:
                codeListWithScoreDict[code] = [code, name]

            codeListWithScoreDict[code].append(float('%.4f' % matchScore))

    
    codeListWithScoreList = [e[1] for e in codeListWithScoreDict.items()]

    if len(methodChosen) == len(apis.supportMethod):
        for i in range(len(codeListWithScoreList)):
            codeListWithScoreList[i].append(float('%.4f' % (
                codeListWithScoreList[i][2] * weightList[0] + codeListWithScoreList[i][3] * weightList[1] +
                codeListWithScoreList[i][4] * weightList[2] + codeListWithScoreList[i][5] * weightList[3]
            )))

        return nlargest(n, codeListWithScoreList, key=lambda x:x[-1])
    else:
        return nlargest(n, codeListWithScoreList, key=lambda x: x[2])




def matchDataIDF_opt(target, searchType, max_candidate_num, matchBody, score_thre, param, methodChosen=apis.supportMethod):
    '''对输入的target（手术名称或者疾病名称），在ICD标准库中搜索最佳匹配的名称。
    
    Args:
        @target: 需要转换的手术名称或者疾病名称
        @searchType: 0：手术名称，1：疾病名称    
        @max_candidate_num: 返回搜出来的前n个
        @matchBody: 是否优先用部位进行匹配
        @score_thre: 匹配得分阈值,如果匹配分数小于阈值，则不加入到搜索结果中
        @param: 手术名称或者疾病名称分词后的结果的统计，用于计算IDF（逆文档频率）
        @methodChosen: 指定分词的方法
    Return:
        A vector contains the candidate ICD code and name, the vector length no greater 
        than max_candidate_num
        Eg. [{"code":"00.8500x001", "name":"全髋关节表面置换术"}] 
    '''
    debug = 0
    #check the input parameters valid or not
    if target == '':
        logger.debug("target name is null")
        return []
    
    if ((searchType == 0) or (searchType == 1)) == False:
        logger.debug("searchType should be 0 or 1, %d is founded"%(searchType))
        return []
    
    #连接数据库获取手术名称或者疾病名称的ICD编码分词后的结果
    code_dir = os.path.dirname(__file__)
    cx = db.connect(f'{code_dir}/CodeData.db')
    cursor = cx.cursor()    
    cx.row_factory = db.Row
    if searchType == 0:
        cursor.execute("select * from opeCode")        
    else:
        cursor.execute("select * from disCode")
        
    #code_list是标准ICD手术名称或者疾病名称的分词结果
    codeList=cursor.fetchall()
    cursor.close()  
    
    opeCodeIDFDict = param['opeIDF']
    disCodeIDFDict = param['disIDF']
    bodyDataDict = param['body']
    opeLength = param['opeLen']
    disLength = param['disLen']   
       
    
    #1). 中文标点符号转换为英文
    target = unicodedata.normalize('NFKC', target)
    
    #2). 去掉标点符号
    symbol=[";", ",", " ", "、", "+", "/", "$"] 
    for s in symbol:
        target = target.replace(s, '')
    
    #对于手术名称查询，去掉疾病相关词汇，否则容易导致分词不准确，比如如果手术名称中含有前列腺癌，
    #会导致在ICD中找不到。因为在ICD名称中没有这个词。
    if searchType == 0:
        disWords = ['癌', '瘤']
        for d in disWords:
            target = target.replace(d, '病损')
    
    #把一些比较具体的部位变成通用的部位
    #后续需要自己提炼一些规则：比如讲词性为fnfn的变成nn
    bodyAbstract = {'左肝外叶':'部分肝叶'}
    for i in bodyAbstract:
        target = target.replace(i, bodyAbstract[i])
    
    #对目标短语用不同方法进行分词
    cutDict = apis.mySegFunc(target, method=methodChosen)       
    
    if debug:
        logger.debug('待查询名称分词后的结果为：{}'.format(cutDict, '\n'))

    # compute TF-IDF for each method each word
    TF_IDF = {method:{} for method in cutDict}
    TF_Frequency = {method:{} for method in cutDict}
    d1 = {}
    
    
    for method in cutDict:        
        #compute the TF for current sample's op name
        #w特征在第n个样本内的归一化TF值为：
        #TF(n, w) = w在样本n中出现的次数 / 样本n中的词的总数        
        for word in cutDict[method]:
            if word not in TF_Frequency[method]:
                TF_Frequency[method][word] = 0
            TF_Frequency[method][word] += 1
            
        for word in TF_Frequency[method]:
            if word not in TF_IDF[method]:
                TF_IDF[method][word] = {}
            TF_IDF[method][word]['TF'] = TF_Frequency[method][word] / len(cutDict[method])
        
        #for word in TF_Frequency[method]:
        #    logger.debug(method, word, 'TF=%4.2f'%(TF_IDF[method][word]['TF']))
        
        
        #计算当前样本手术名称的IDF，对人体部位的关键词增加匹配的权重
        for word in set(cutDict[method].keys()):            
            #计算权重
            theta = 1            
            if matchBody == 1:
                if word in bodyDataDict['Raw']:
                    theta = 3
                elif cutDict[method][word]['nature']=='f' and len(word)==1:
                    #如果是一个字的方位词，则降低权重，比如前、后、下
                    theta = 0.5
            #计算逆文档频率：当前词在ICD定义的所有手术名称中的“常见”程度
            #IDF(w)=log(所有文档的总数 / (包含w关键词的文档总数 + 1))
            if searchType == 0:
                TF_IDF[method][word]['IDF'] = np.log(len(codeList) / (1 + opeCodeIDFDict[method].get(word, 0))) * theta
            else:
                TF_IDF[method][word]['IDF'] = np.log(len(codeList) / (1 + disCodeIDFDict[method].get(word, 0))) * theta
            
            TF_IDF[method][word]['TFIDF'] = TF_IDF[method][word]['TF'] * TF_IDF[method][word]['IDF']


        #for word in set(cutDict[method].keys()):
        #    logger.debug(method, word, 'TFIDF=%4.2f'%(TF_IDF[method][word]['TFIDF']))

        #计算当前样本所有关键词的TF-IDF的平方和均方
        d1[method] = sum([TF_IDF[method][key]['TFIDF']**2 for key in TF_IDF[method]])**0.5
        if sum([TF_IDF[method][key]['TFIDF']**2 for key in TF_IDF[method]])**0.5 == 0:
            logger.debug('error')
    
    #先将ICD库中的样本进行一遍过滤，筛掉相关度很低的样本。只对剩下的样本进行计算相关性得分。
    opNameICDList = [w[1] for w in codeList]    
    candidate_code = {w:{} for w in target}
    target_cut = [e for e in cutDict['%s'%(methodChosen[0])]]
    
    #优先按照疾病部位进行过滤，如果目标手术名称里有身体部位，则只保留候选样本中含有相同身体部位的样本
    #如果目标手术名称里没有身体部位，则按照别的关键词筛选
    target_body = [w for w in target_cut if w in bodyDataDict['Raw']]
    if len(target_body) > 0:
        candidate_body_code = {w:{} for w in target_body}
        for w in target_body:
            candidate_body_code[w] = [idx for idx in range(len(codeList)) if opNameICDList[idx].find(w)>-1]
        #合并每个词的相关样本集合取并集
        final_candidate_code = []
        for w in target_body:
            final_candidate_code = list(set(final_candidate_code + candidate_body_code[w]))
    else:
        #在ICD候选样本库中查询，如果样本库包含分词后的任一词，则保留当前样本
        for w in target_cut:
            candidate_code[w] = [idx for idx in range(len(codeList)) if opNameICDList[idx].find(w)>-1]
        #合并每个词的相关样本集合取并集
        final_candidate_code = []
        for w in target_cut:
            final_candidate_code = list(set(final_candidate_code + candidate_code[w]))
    
    #在候选集中找最match的code    
    codeListWithScoreDict = {}
    for i in final_candidate_code:
        codeRecord = codeList[i]
        code = codeRecord[0]
        name = codeRecord[1]
        ICDCutDict = json.loads(codeRecord[2])
             
        for method in methodChosen:
            # compute current matching score
            d2 = sum([float(ICDCutDict[method][key]['IDF'])**2 for key in ICDCutDict[method]])**0.5
            denominator = d1[method] * d2
            numerator = 0
            for word in cutDict[method]:
                #待匹配的手术名称里的关键词是否出现在ICD编码词典中
                checkMatch = dictMatchFlag(word, ICDCutDict[method])
                if checkMatch[0]:
                    numerator = numerator + ICDCutDict[method][checkMatch[1]]['IDF']
                    #logger.debug(name, word, numerator)
                        
            matchScore = numerator
                
            #1 : take the max
            if code not in codeListWithScoreDict:
                codeListWithScoreDict[code] = [code, name]

            codeListWithScoreDict[code].append(float('%.4f' % matchScore))
    
    codeListWithScoreList = [e[1] for e in codeListWithScoreDict.items()]

    if len(methodChosen) == len(apis.supportMethod):
        weightList = [1, 0, 0, 0, 0]
        for i in range(len(codeListWithScoreList)):
            codeListWithScoreList[i].append(float('%.4f' % (
                codeListWithScoreList[i][2] * weightList[0] + codeListWithScoreList[i][3] * weightList[1] +
                codeListWithScoreList[i][4] * weightList[2] + codeListWithScoreList[i][5] * weightList[3]
            )))
        
        temp=nlargest(max_candidate_num, codeListWithScoreList, key=lambda x:x[-1])
    else:
        temp=nlargest(max_candidate_num, codeListWithScoreList, key=lambda x:x[2])

    #reformat the result to vector of dict
    temp2 = []
    for i in range(len(temp)):
        #匹配得分需要大于一定的值
        if temp[i][2] > score_thre:
            d0 = {'code':temp[i][0], 'name':temp[i][1]}
            temp2.append(d0)
    return temp2

