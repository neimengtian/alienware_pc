rm -rf /usr/bin/python
ln -s /usr/bin/python3  /usr/bin/python

coding="set fileencodings=utf-8,ucs-bom,gb18030,gbk,gb2312,cp936\nset termencoding=utf-8\nset encoding=utf-8"

echo $coding >> /etc/vimrc
