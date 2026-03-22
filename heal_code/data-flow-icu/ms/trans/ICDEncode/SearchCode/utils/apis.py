import jieba.posseg as pseg
import os
from trans.ICDEncode.SearchCode import jsonPath
import json
stopWords = ['人工', '的', '左', '右', '双']

supportMethod = ['HanLP', 'jieba', '1_gram', '2_gram', '3_gram']

def mySegFunc(string, method):
    for word in stopWords:
        if word in string:
            string = string.replace(word, '')
    RO = lambda x: x.replace('(', '').replace(')', '')
    result = {}   
    
    
    for m in method:
#        if m == 'HanLP':
#            try:
#               result['HanLP'] = {e.word: {'nature': str(e.nature)} for e in HanLP.segment(RO(string))}
#            except:
#                result['HanLP'] = {}
        if m == 'jieba':
            try:
                result['jieba'] = {e.word: {'nature':str(e.flag)} for e in pseg.cut(RO(string))}
            except:
                result['jieba'] = {}                    
        elif 'gram' in m:
            n_grams = int(m.split('_')[0])
            targetStr = RO(string)
            if len(string) > n_grams:
                result['%s_gram' % n_grams] = {e: {'nature': ''} \
                                               for e in
                                               [targetStr[e:e + n_grams] for e in range(len(RO(string)) - n_grams + 1)]}
            else:
                result['%s_gram' % n_grams] = {string: {'nature': ''}}
    return result

dateTimeMode = '%Y-%m-%d'

def saveJsonData(dataDict, fileName):
    with open(os.path.join(jsonPath, fileName), 'w') as f:
        json.dump(dataDict, f)
    print('Saved', fileName)

def getJsonData(fileName, showMessage=True):
    with open(os.path.join(jsonPath, fileName), 'r') as f:
        data = json.load(f)
    if showMessage:
        print('load', fileName)
    return data

def getJsonDataFromPath(fullPath, showMessage=True):
    with open(fullPath, 'r') as f:
        data = json.load(f)
    if showMessage:
        print('load', fullPath)
    return data

def saveJsonDataToPath(dataDict, fullPath, showMessage=True):
    with open(fullPath, 'w') as f:
        json.dump(dataDict, f)
    if showMessage:
        print('Saved', fullPath)

def removeJsonData(fileName):
    os.remove(os.path.join(jsonPath, fileName))

if __name__ == '__main__':
    print(mySegFunc('肿瘤切除'))
