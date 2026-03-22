password='hsroot'

create_config() {
expect -c "
set timeout -1;
spawn jupyter-notebook --generate-config;
expect {
{*Overwrite*} {send -- y\r;exp_continue;}
eof {exit 0;}
};"
}

input_password() {
expect -c "
set timeout -1;
spawn jupyter-notebook password;
expect {
{*Enter password:*} {send -- $password\r;exp_continue;}
{*Verify password:*} {send -- $password\r;exp_continue;}
eof {exit 0;}
};"
}

create_config
input_password
